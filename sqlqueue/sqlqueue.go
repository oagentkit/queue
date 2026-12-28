package sqlqueue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// DefaultTable 缺省任务表名。
const DefaultTable = "agentkit_task"

// 列宽上限，与 Migrate 的 DDL 由同一组常量派生（queue#85，pglease#34/
// sqllease#83 同族）——两处各写一个数字、改一处忘另一处，本缺陷就会复现。
//
// task_id 是任务的主键与业务载荷的句柄：MySQL 非 strict 下超长值**静默截断**，
// 两个语义不同的任务塌成同一条主键，或 ClaimNextPending 返回被截断的 id 让
// 宿主查到别人的载荷；runner_id 截断后两个副本互认同一身份，心跳互相续命
// （queue#42 形态）。⚠️ SQL 的 VARCHAR(n) 按**字符**计而非字节，判据取
// rune 数——逐字节判会把 64 个汉字（64 字符 / 192 字节）误拒成超限。
const (
	MaxTaskIDLen   = 64
	MaxRunnerIDLen = 128
)

// 任务行状态（宿主直查/监控用；done/failed 等业务终态由宿主自写，不入此列）。
const (
	// StatusPending 待领取（入队初态；失联复位的落点）。
	StatusPending = "pending"
	// StatusRunning 已被某副本领取、执行中（heartbeat_at 是存活信号）。
	StatusRunning = "running"
	// StatusDeadLetter 终态：毒任务重试超限后的归宿（queue#70）。claim 只取
	// pending，死信行就此退出重试循环；库不自动重驱，人工重驱 =
	// `UPDATE ... SET status='pending', attempts=0`。
	StatusDeadLetter = "dead_letter"
)

// claimRetries 单轮 Claim 的竞态重试上限：候选被抢 → 换下一候选；上限内
// 全部被抢视作本轮无任务（下轮守护循环再试）。正常负载下一两次即命中。
const claimRetries = 8

// ErrTaskIDTooLong 超过 MaxTaskIDLen（queue#85）。Enqueue 是运行期入口（有
// error 返回，不必像 New 那样 panic），单独成哨兵是为了让调用方能用 errors.Is
// 判定「这是配置问题不是存储故障」——超长 task_id 到 DB 那层，PG/MySQL strict
// 报 driver 通用错误（读不出哪个参数、上限多少），MySQL 非 strict **静默截断**，
// SQLite 原样放行，没有一种会指出「你的 taskID 太长了」。
var ErrTaskIDTooLong = errors.New("sqlqueue: taskID 超长（上限 64 字符）")

// ErrInvalidStaleAfter ResetRunningToPending 的 staleAfter 非正值（oagentkit/queue#204）。
//
// 失联判据是 `heartbeat_at < now - staleAfter`：负值/0 时谓词恒真，把心跳刚写的
// running 行也全部复位回 pending，另一副本立即重领——原 worker 仍在执行，同一条
// 任务双跑且无故障前提、无告警。Store 是文档明示的可独立驱动面（绕过 worker.Pool
// 的构造期 HeartbeatInterval>=StaleAfter 闸门），故闸门必须落在 Store 方法本身上。
var ErrInvalidStaleAfter = errors.New("sqlqueue: staleAfter 必须为正（负值/0 让失联判据恒真，会把心跳新鲜的在跑任务全部复位重派）")

// tableIdentRe 表名安全白名单（防拼接注入，sqllease/pglease 同款）。
var tableIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Dialect SQL 方言（Postgres / MySQL / SQLite）。
type Dialect int

const (
	// Postgres PostgreSQL（占位符 $N，now() + make_interval）。
	Postgres Dialect = iota
	// MySQL MySQL / MariaDB（占位符 ?，NOW() ± INTERVAL）。
	MySQL
	// SQLite SQLite（占位符 ?，strftime('%s','now') unixepoch REAL）。
	SQLite
)

// Store worker.TaskQueue 的 SQL 参考实现（三方言）。runnerID 标识本实例
// （心跳归属与失联判定的主体）。
type Store struct {
	db       *sql.DB
	dialect  Dialect
	table    string
	runnerID string
	// maxAttempts 重试上限（queue#70，语义按 queue#86 修正为真实执行次数）：
	// n>0 时失联复位把已执行满 n 次的行置入终态 dead_letter 而非 pending；
	// 0（缺省）不封顶——既有行为。终态判据绑定 attempts >= 2n-1（attempts 计数
	// 口径是 claim 与 reset 各 +1，见 ResetRunningToPending 的折算说明）。
	maxAttempts int
}

// New 构造（表名用 DefaultTable；WithTable 覆盖；重试上限可选 WithMaxAttempts）。
//
// runnerID 是**副本身份**（心跳归属 `WHERE runner_id = ?` 与失联复位的键），
// 必须每实例唯一且非空：空身份让多副本在心跳/复位层互相认作对方——互相续命
// （死副本的任务永不复位，静默丢失，queue#42 形态）或互相复位（误判失联），
// 且全程零报错（queue#43 空身份家族）。
//
// 构造期 fail-fast（panic，与 worker.NewLeaderElector 同一道纪律，
// oagentkit/queue#69）：nil db 与空/超长 runnerID 都是装配期语义破坏——nil db
// 只会把 panic 推迟到首次用语句的 goroutine（常在后台），空身份则静默失效；
// 超长 runnerID 的报错点若推迟到 DB 层会在**首次 claim**（后台守护循环里，
// 装配期反馈彻底丢失），MySQL 非 strict 下还会静默截断成另一个副本的身份
// （心跳互相续命，queue#42 形态，queue#85）。
func New(db *sql.DB, dialect Dialect, runnerID string) *Store {
	if db == nil {
		panic("sqlqueue: New db 不能为 nil——nil *sql.DB 只会把 panic 推迟到首次用语句的 goroutine（常在后台，调用方毫无拦截机会），必须在构造期拦截")
	}
	if runnerID == "" {
		panic("sqlqueue: New runnerID 不能为空——runnerID 是副本身份（心跳归属 WHERE runner_id=? 的键），空身份让多副本互相续命/互相复位且零报错（oagentkit/queue#43 同族、queue#42 静默丢失形态），必须每实例唯一")
	}
	// 长度闸门与空身份同一道（queue#85）：上限由 MaxRunnerIDLen 派生 Migrate
	// 的 VARCHAR(128)，rune 口径（VARCHAR(n) 按字符计，逐字节判会误拒汉字身份）。
	if n := utf8.RuneCountInString(runnerID); n > MaxRunnerIDLen {
		panic(fmt.Sprintf("sqlqueue: New runnerID 超长（上限 %d 字符，实得 %d）——超长值到 DB 层报 driver 通用错误且报错点在首次 claim（后台），MySQL 非 strict 下更会静默截断成他副本的身份（oagentkit/queue#85）", MaxRunnerIDLen, n))
	}
	return &Store{db: db, dialect: dialect, table: DefaultTable, runnerID: runnerID}
}

// WithTable 指定任务表名（非空且匹配标识符白名单才生效）。
func (s *Store) WithTable(name string) *Store {
	if name != "" && tableIdentRe.MatchString(name) {
		s.table = name
	}
	return s
}

// WithMaxAttempts 设置任务重试上限，返回自身（链式；n<=0 = 不封顶，即缺省行为）。
//
// 语义（oagentkit/queue#86 修正）：**n 是真实执行次数**——一个任务至多被领取
// 执行 n 次；第 n 次执行后若心跳再次失联，ResetRunningToPending 把它置入终态
// dead_letter（归属清空）而非 pending。WithMaxAttempts(3) 的任务恰好执行 3 次。
//
//   - attempts 计数口径不变（queue#70 既有契约）：每次 claim 与每次失联复位
//     各 +1，「领取 → 失联复位」一个完整周期消耗 2 个计数。终态判定在复位时
//     把计数**折算成执行次数**（复位时点已执行次数 = (attempts+1)/2），等价于
//     判 `attempts >= 2n-1`——此前直接拿计数判 `attempts >= n`，实际执行次数
//     是 floor(n/2)+1，与 API 名字承诺的「尝试次数」对不上（n=3 拿到 2 次）；
//   - dead_letter 行的 attempts 定格在 2n（第 n 次复位的自增后），人工重驱
//     照旧 `UPDATE ... SET status='pending', attempts=0`；
//   - 零值（不调用本方法）不封顶，毒任务照旧无限重试——兼容性红线，本次
//     修正不触碰缺省路径的 SQL。
//
// ⚠️ 副本抖动（OOM 重启/滚动发布/节点驱逐）同样消耗预算：失联复位的任务
// 即便从未真正跑完也算「执行过一次」。staleAfter 期内频繁抖动的宿主应把 n
// 折进抖动轮数，或监控 dead_letter 面的人工重驱频率。
//
// 死信面与观测（queue#70 既有）：
//
//   - 死信行可直查：`SELECT ... WHERE status = 'dead_letter'`（状态常量
//     StatusDeadLetter），监控/告警/人工排查都吃这一面；
//   - 人工重驱：`UPDATE ... SET status = 'pending', attempts = 0`；
//   - 不想碰表内状态的宿主：实现/探测 worker.DetailedClaimer，领取侧直接
//     拿 attempts（含本次领取的计数）。
//
// 建议宿主一律显式设 n（按 staleAfter 周期与业务可容忍重试轮数折算）。
func (s *Store) WithMaxAttempts(n int) *Store {
	s.maxAttempts = max(n, 0)
	return s
}

func (s *Store) ph(i int) string {
	if s.dialect == Postgres {
		return fmt.Sprintf("$%d", i)
	}
	return "?"
}

func (s *Store) nowMinus(phSecs string) string {
	switch s.dialect {
	case Postgres:
		return fmt.Sprintf("now() - make_interval(secs => %s)", phSecs)
	case MySQL:
		return fmt.Sprintf("DATE_SUB(NOW(), INTERVAL %s SECOND)", phSecs)
	default:
		return fmt.Sprintf("strftime('%%s','now') - %s", phSecs)
	}
}

func (s *Store) nowFn() string {
	if s.dialect == SQLite {
		return "strftime('%s','now')"
	}
	return "NOW()" // PG/MySQL 大小写均可
}

// ClaimNextPending 原子抢占下一个 pending 任务（worker.TaskQueue 实现）。
// 候选 SELECT（created_at FIFO）只是提示；状态迁移在单语句守卫 UPDATE
// （WHERE task_id=? AND status='pending'）里完成——竞态败者重试下一候选，
// 双副本不可能同持一个任务。
func (s *Store) ClaimNextPending(ctx context.Context) (string, bool, error) {
	id, _, ok, err := s.ClaimNextPendingDetailed(ctx)
	return id, ok, err
}

// ClaimNextPendingDetailed 是 ClaimNextPending 的加强版：额外返回领取时点的
// attempts 计数（worker.DetailedClaimer 实现，oagentkit/queue#70）。
//
// attempts 是**含本次领取**的值：首次领取 = 1，失联复位一轮后重领 = 3
// （claim+reset+claim）。宿主据此可在消费侧实现自己的毒任务闸门（例如
// attempts > N 时改走本地死信处理），无需直查内部表。ok=false 时 attempts
// 无意义（恒 0）。
//
// 返回值即本次守卫 UPDATE 真实落库的 attempts（oagentkit/queue#98）：
// PG/SQLite 用 `UPDATE ... RETURNING attempts`，自增与读取同语句原子完成；
// MySQL 无 RETURNING，守卫 UPDATE 命中后**立即**重读同一行（行刚被本调用
// 置为 running、heartbeat_at 写为当前时钟，复位判据 heartbeat_at <
// now()-staleAfter 在语句级粒度内不可能命中，他副本的 claim 守卫又只认
// pending——重读窗口内无写者，读到的就是本调用写的值）。
//
// 此前返回「候选 SELECT 快照 +1」，隐含断言「SELECT 与 UPDATE 之间 attempts
// 不变」——该断言不成立：ResetRunningToPending 也做 attempts+1 且把 running
// 行改回 pending，并发的「他副本 claim → 复位」复合序列落进 SELECT→UPDATE
// 窗口时，本调用的守卫 UPDATE 仍然命中（行又变回 pending），返回值却比库内
// 实际值少 2——毒任务闸门系统性偏低报、晚触发（queue#98）。
func (s *Store) ClaimNextPendingDetailed(ctx context.Context) (string, int, bool, error) {
	for range claimRetries {
		var candidate string
		q := fmt.Sprintf(`SELECT task_id FROM %s WHERE status = '%s'
ORDER BY created_at, task_id LIMIT 1`, s.table, StatusPending)
		if err := s.db.QueryRowContext(ctx, q).Scan(&candidate); err != nil {
			if err == sql.ErrNoRows {
				return "", 0, false, nil
			}
			return "", 0, false, err
		}
		if s.dialect == MySQL {
			id, attempts, ok, err := s.claimMySQL(ctx, candidate)
			if err != nil {
				return "", 0, false, err
			}
			if ok {
				return id, attempts, true, nil
			}
			// 候选被他副本抢先 → 重试下一候选
			continue
		}
		// PG / SQLite：RETURNING 把「自增」与「读取」收进同一条语句——返回值
		// 不再依赖任何窗口假设，落库多少返回多少（oagentkit/queue#98）。
		q = fmt.Sprintf(`UPDATE %s SET status = '%s', runner_id = %s,
heartbeat_at = %s, attempts = attempts + 1
WHERE task_id = %s AND status = '%s' RETURNING attempts`,
			s.table, StatusRunning, s.ph(1), s.nowFn(), s.ph(2), StatusPending)
		var attempts int
		err := s.db.QueryRowContext(ctx, q, s.runnerID, candidate).Scan(&attempts)
		if err != nil {
			if err == sql.ErrNoRows {
				// 候选被他副本抢先（守卫落空，无返回行）→ 重试下一候选
				continue
			}
			return "", 0, false, err
		}
		return candidate, attempts, true, nil
	}
	return "", 0, false, nil
}

// claimMySQL MySQL 方言的 claim 尾段：无 RETURNING，守卫 UPDATE 命中后立即
// 重读 attempts。重读窗口内无写者（见 ClaimNextPendingDetailed 文档），
// 读到的即本调用落库的值。
func (s *Store) claimMySQL(ctx context.Context, candidate string) (string, int, bool, error) {
	q := fmt.Sprintf(`UPDATE %s SET status = '%s', runner_id = %s,
heartbeat_at = %s, attempts = attempts + 1
WHERE task_id = %s AND status = '%s'`,
		s.table, StatusRunning, s.ph(1), s.nowFn(), s.ph(2), StatusPending)
	res, err := s.db.ExecContext(ctx, q, s.runnerID, candidate)
	if err != nil {
		return "", 0, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", 0, false, err
	}
	if n == 0 {
		// 候选被他副本抢先 → 交给调用方重试下一候选
		return "", 0, false, nil
	}
	q = fmt.Sprintf(`SELECT attempts FROM %s WHERE task_id = %s`, s.table, s.ph(1))
	var attempts int
	if err := s.db.QueryRowContext(ctx, q, candidate).Scan(&attempts); err != nil {
		return "", 0, false, err
	}
	return candidate, attempts, true, nil
}

// TouchRunningHeartbeats 续期本实例 running 任务的心跳（批量单 UPDATE）。
//
// 这是 worker.TaskQueue 的盲续语义：**不区分「我在跑它」与「它归我」**，
// 故 runTask 已退出的任务也会被续活（oagentkit/queue#42）。Pool 检测到本类型
// 实现了 worker.ScopedHeartbeater（见下）后不再调用本方法；保留它是为了
// 接口完整性与「不用 Pool、直接驱动队列」的宿主。
func (s *Store) TouchRunningHeartbeats(ctx context.Context) error {
	q := fmt.Sprintf(`UPDATE %s SET heartbeat_at = %s
WHERE runner_id = %s AND status = 'running'`, s.table, s.nowFn(), s.ph(1))
	_, err := s.db.ExecContext(ctx, q, s.runnerID)
	return err
}

// TouchHeartbeatsFor 只续期 taskIDs 中属于本实例且在跑的任务心跳
// （worker.ScopedHeartbeater 实现）。
//
// 三重守卫缺一不可：runner_id 防续他实例的行，status='running' 防把已终态
// 的行续回新鲜，task_id IN (...) 是本次修复的实质——不在续期集里的行
// （runTask 已 panic/报错/成功退出的）心跳就此冻结，staleAfter 后由
// ResetRunningToPending 复位重跑。
func (s *Store) TouchHeartbeatsFor(ctx context.Context, taskIDs []string) error {
	if len(taskIDs) == 0 {
		// 空集绝不能退化成「无过滤条件」——那是盲续，正是要修的东西
		return nil
	}
	marks := make([]string, len(taskIDs))
	args := make([]any, 0, len(taskIDs)+1)
	args = append(args, s.runnerID) // 占位符 1 是 runner_id
	for i, id := range taskIDs {
		marks[i] = s.ph(i + 2)
		args = append(args, id)
	}
	q := fmt.Sprintf(`UPDATE %s SET heartbeat_at = %s
WHERE runner_id = %s AND status = 'running' AND task_id IN (%s)`,
		s.table, s.nowFn(), s.ph(1), strings.Join(marks, ", "))
	_, err := s.db.ExecContext(ctx, q, args...)
	return err
}

// ResetRunningToPending 重置心跳已死的 running 任务（返回处理条数：回 pending
// 与进死信的行都计入）。失联判定走 DB 时钟（heartbeat_at < now - staleAfter）。
//
// staleAfter 必须为正（oagentkit/queue#204）：<=0 时失联判据恒真，全部在跑任务
// 会被复位重派——原 worker 仍在执行，at-least-once 退化成系统性双跑。非正值在
// 触库前返回 ErrInvalidStaleAfter（0 条、无 SQL）。该值还应远大于单任务执行时长
// 上限（worker.Pool 的 StaleAfter 文档同款约束）。
// 重试上限（WithMaxAttempts，oagentkit/queue#70；判据按真实执行次数折算，
// oagentkit/queue#86）：设了上限（n>0）时，已执行满 n 次的失联行不再回
// pending，而是置入**终态** dead_letter——毒任务在有限轮内退出「复位→重领→
// 再失败」循环。未满 n 次的行照旧回 pending 重试。零值（缺省）不封顶：全部
// 回 pending，与既有行为逐字一致。
//
// 折算口径：attempts 计数是 claim 与 reset 各 +1（queue#70 既有契约），一个
// 「领取 → 失联复位」周期消耗 2 个计数、对应 1 次真实执行——复位时点的
// 已执行次数 = (attempts+1)/2。SQL 里判 `attempts >= 2n-1`（阈值在 Go 侧由
// n 算出，不在 SQL 里做除法——MySQL 的 `/` 是小数除法，`(attempts+1)/2 >= n`
// 在三方言下不等价）。此前直接判 `attempts >= n`，实际允许的执行次数是
// floor(n/2)+1，与 WithMaxAttempts 承诺的「n 次尝试」对不上（queue#86）。
//
// attempts 两种落点都 +1（计数口径不变）；dead_letter 行的归属照常清空，
// 计数随最后一次复位定格（= 2n），后续 claim/reset 不再碰它。
func (s *Store) ResetRunningToPending(ctx context.Context, staleAfter time.Duration) (int64, error) {
	if staleAfter <= 0 {
		return 0, fmt.Errorf("%w: 实得 %v", ErrInvalidStaleAfter, staleAfter)
	}
	var q string
	var args []any
	if s.maxAttempts > 0 {
		// 2n-1：复位时点 attempts=2k-1 ⟺ 已执行 k 次（见上），判
		// `attempts >= 2n-1` 即「已执行 ≥ n 次」。阈值在 Go 侧折算，
		// SQL 判据形状与计数口径保持不变。
		q = fmt.Sprintf(`UPDATE %s SET status = CASE WHEN attempts >= %s THEN '%s' ELSE '%s' END,
runner_id = NULL, attempts = attempts + 1
WHERE status = '%s' AND heartbeat_at < %s`,
			s.table, s.ph(1), StatusDeadLetter, StatusPending, StatusRunning, s.nowMinus(s.ph(2)))
		args = []any{2*s.maxAttempts - 1, staleAfter.Seconds()}
	} else {
		q = fmt.Sprintf(`UPDATE %s SET status = '%s', runner_id = NULL, attempts = attempts + 1
WHERE status = '%s' AND heartbeat_at < %s`,
			s.table, StatusPending, StatusRunning, s.nowMinus(s.ph(1)))
		args = []any{staleAfter.Seconds()}
	}
	res, err := s.db.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Enqueue 追加一个 pending 任务（TaskQueue 接口外的宿主便利入口：
// 接口只约定消费面三方法，入队由宿主直插本表——本方法是等价快捷方式）。
//
// 超长 taskID → ErrTaskIDTooLong（queue#85）：校验在触库之前——task_id 是
// 主键与业务载荷的句柄，超长值交到 DB 层，PG/MySQL strict 报 driver 通用
// 错误、MySQL 非 strict 静默截断（两个语义不同的任务塌成同一条主键，或
// claim 返回被截断的 id 让宿主查到别人的载荷）、SQLite 原样放行。rune 口径
// 与 Migrate 的 VARCHAR(MaxTaskIDLen) 同源。
func (s *Store) Enqueue(ctx context.Context, taskID string) error {
	if n := utf8.RuneCountInString(taskID); n > MaxTaskIDLen {
		return fmt.Errorf("%w: 实得 %d 字符", ErrTaskIDTooLong, n)
	}
	q := fmt.Sprintf(`INSERT INTO %s (task_id, status, runner_id, heartbeat_at, created_at, attempts)
VALUES (%s, 'pending', NULL, NULL, %s, 0)`, s.table, s.ph(1), s.nowFn())
	_, err := s.db.ExecContext(ctx, q, taskID)
	return err
}

// Migrate 建任务表与两个索引（幂等；MySQL 无 CREATE INDEX IF NOT EXISTS，
// 走 information_schema 判存）。列宽由 MaxTaskIDLen/MaxRunnerIDLen 派生
// （queue#85）。
//
// MySQL 判存必须带 `table_schema = DATABASE()`（queue#87）：
// information_schema.statistics 是**跨库**视图，只按 table_name + index_name
// 判存时，同一实例上任意一个 schema 里有同名表 + 同名索引（索引名由表名派生，
// 同名表必然同名索引——dev/staging/prod 三库并存、mysqldump 复制库、多租户
// 每租户一 schema 都命中），本 schema 的 Migrate 就会误判「已存在」并跳过，
// 索引**永不创建**且零报错——任务表是高频读写面，缺索引直接表现为吞吐下降
// 与 DB CPU 上涨，排查方向会被引向「任务太多」。绑 DATABASE() 而非在语句里
// 调用，是避开个别代理/中间件对语句内 DATABASE() 的支持差异。
func (s *Store) Migrate(ctx context.Context) error {
	ts := map[Dialect]string{Postgres: "TIMESTAMPTZ", MySQL: "DATETIME", SQLite: "REAL"}[s.dialect]
	// 索引名直接算出来（queue#87 顺带）：从自己刚拼的 ALTER 字符串里反解
	// 既脆弱也无必要。
	idxStatus := fmt.Sprintf("%s_status_created", s.table)
	idxRunner := fmt.Sprintf("%s_runner_status", s.table)
	createIdx := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (status, created_at)`, idxStatus, s.table)
	createHB := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (runner_id, status)`, idxRunner, s.table)
	if s.dialect == MySQL {
		createIdx = fmt.Sprintf(`ALTER TABLE %s ADD INDEX %s (status, created_at)`, s.table, idxStatus)
		createHB = fmt.Sprintf(`ALTER TABLE %s ADD INDEX %s (runner_id, status)`, s.table, idxRunner)
	}
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
  task_id     VARCHAR(%d) PRIMARY KEY,
  status      VARCHAR(16) NOT NULL DEFAULT 'pending',
  runner_id   VARCHAR(%d),
  heartbeat_at %s,
  created_at  %s NOT NULL,
  attempts    INT NOT NULL DEFAULT 0
)`, s.table, MaxTaskIDLen, MaxRunnerIDLen, ts, ts)); err != nil {
		return err
	}
	for _, q := range []struct{ stmt, name string }{{createIdx, idxStatus}, {createHB, idxRunner}} {
		if s.dialect == MySQL {
			var n int
			if err := s.db.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?`,
				s.table, q.name).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				continue // 本 schema 已存在，跳过
			}
		}
		if _, err := s.db.ExecContext(ctx, q.stmt); err != nil {
			return err
		}
	}
	return nil
}
