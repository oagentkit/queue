// Package worker DB 即队列 worker pool。
//
// 与 goagent-kernel/worker.Loop 的分界（kernel#507 裁决，2026-11-26）：
// 本包是**DB 即队列数据面驱动**（ClaimNextPending 单语句原子抢占，handler
// 无凭据，安全=心跳存活 + 失联复位重跑），kernel/worker.Loop 是**编排任务
// 驱动**（Board 多态领取 + DAG + token+fence 凭据租约 + 凭据接管恢复）。
// 交集只有薄骨架（ctx 轮询节拍、心跳与续期分离、排水次序、panic 隔离），
// 底座已单源（oekit/concurrency/loop、async）；依赖方向互禁（矩阵内仓不得
// 依赖 kernel；kernel 不落库）⇒ 各自成文、不抽共享骨架。
// 裁决全文见 oagentkit/goagent-kernel#507。
// webhook/API 同步路径只落库（pending）即返回，N 个 worker 从表拉 pending（原子抢占）执行。
// 心跳续期 + 过期重置 + 两阶段优雅停机。
package worker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/loop"
	"github.com/oekit/logx"
)

// 默认参数。比值纪律：HeartbeatInterval 必须 ≪ StaleRunningAfter（量化建议
// ≥5×，见 TaskQueue doc 的时序约束段）——90s / 15s = 6×；此前 20s 的缺省是
// 4.5×，低于文档自己的建议值（oagentkit/queue#88）。心跳周期是每 worker 每
// 周期一次的 DB 写，15s 的增量成本可忽略；StaleRunningAfter 保持 90s（argus
// 在役值，失联复位延迟不变）。
const (
	HeartbeatInterval = 15 * time.Second
	StaleRunningAfter = 90 * time.Second
	// queueCallTimeout 单次守护队列调用限时（心跳续期/过期复位共用）。
	queueCallTimeout = 5 * time.Second
)

// hardExitTimeout 停机第二段/心跳等待的兜底：超过即认定对方不理会 ctx，
// 打 Warn 留痕后继续收尾（不能因为一个卡死的 goroutine 让 Close 永不返回）。
//
// 用 var 不用 const：用例要把 10s 压到毫秒级才能验到那条 Warn，否则单个
// 用例固定烧 10s。除测试外无人改它。
var hardExitTimeout = 10 * time.Second

// TaskQueue 任务队列存储接口（调用方实现，如 GORM/MySQL/Redis）。
//
// # 时序约束（宿主自实现者的正确性红线，oagentkit/queue#25；可配字段
// oagentkit/queue#88）
//
// TouchRunningHeartbeats 与 ResetRunningToPending 由 Pool 两个独立 goroutine
// 分别调用，周期经 Pool.HeartbeatInterval 与 Pool.StaleAfter 配置（0 = 缺省
// 15s / 90s；Start 对「HeartbeatInterval >= StaleAfter」构造期 panic）。组合
// 约束没有运行期兜底——装配期把两个值配对，否则失效只以「同一任务双跑」的
// 形式爆出来：
//
//   - 心跳周期（Pool.HeartbeatInterval）必须 ≪ 失联阈值（Pool.StaleAfter）：
//     **量化建议 ≥5×**（argus 在役配比 stale_after=90s / 心跳 10s；本包缺省
//     90s / 15s = 6×）。反例：心跳 60s、staleAfter 90s——一次 GC 停顿或网络
//     抖动错过一个心跳周期，running 任务即被误判失联重置 → 另一副本接手 →
//     双跑；
//   - Pool.StaleAfter 必须 > 单任务的正常执行时长上限：任务执行超过
//     staleAfter 且心跳同步失败时，重置会在任务仍在跑时发生（长 LLM 调用、
//     大批量导出、跨网段部署的宿主必须调大它；心跳在跑 = 存活信号，实现方
//     不得只在任务结束时写）；
//   - 优雅停机（Pool.Close 的 grace 排水）窗口内**心跳继续续期**：Pool 用
//     独立于 loopCtx 的 hbCtx 驱动心跳 goroutine（排水中任务仍活着，不该
//     被他副本判失联接管——自实现的排水逻辑要保住同一承诺）；
//   - ClaimNextPending 的状态迁移必须单语句原子（WHERE status='pending'
//     守卫），SELECT-then-UPDATE 两步会竞窗双抢。
//
// 参考实现：sqlqueue.Store（database/sql，PostgreSQL/MySQL/SQLite 三方言，
// 上述纪律一次做对）；argus 的 DB 即队列实现（三方言在役）是素材来源。
type TaskQueue interface {
	// ClaimNextPending 原子抢占下一个 pending 任务（pending → running）。
	ClaimNextPending(ctx context.Context) (taskID string, ok bool, err error)
	// TouchRunningHeartbeats 续期本实例 running 任务的心跳。
	//
	// 实现方若想支持「本进程已不再执行的任务尽快失联复位」，请**额外**实现
	// ScopedHeartbeater：Pool 会优先走按在飞任务集续期，本方法不再被调用。
	// 未实现时本方法是盲续——它按 runner_id 续期全部 running 行，包括
	// runTask 已 panic/报错退出、但行仍停在 running 的任务（oagentkit/queue#42）。
	TouchRunningHeartbeats(ctx context.Context) error
	// ResetRunningToPending 重置心跳已死的 running 任务回 pending。
	ResetRunningToPending(ctx context.Context, staleAfter time.Duration) (int64, error)
}

// ScopedHeartbeater 是 TaskQueue 的**可选能力**（类型断言探测，不改 TaskQueue
// 接口本身）：TaskQueue 的实现方在仓外（宿主自实现的 GORM/Redis 队列），
// 往接口里加方法就是破坏性变更——所有现有实现当场编译不过。用可选接口
// 表达「能做得更好的一种实现」，未实现者行为一字不变。
//
// 实现本接口后，Pool 的心跳只续期「本进程真正在跑」的任务；runTask 返回
// （成功、报错、panic）后该任务立即移出续期集，其 heartbeat_at 随之冻结，
// staleAfter 后由 ResetRunningToPending 复位重跑——这正是
// Pool.runTask 注释宣称的恢复契约。
//
// # 为什么必须按任务集续期（oagentkit/queue#42）
//
// 盲续（TouchRunningHeartbeats）的结构性缺陷不是一个 bug 而是一个
// 不可能同时成立的两难：
//
//   - 任务 panic/报错后，行仍停在 status='running' + runner_id=本实例
//     （Pool 不写终态，宿主负责）；
//   - 只要本进程还活着（继续领别的任务、心跳继续跑），盲续就会把这些行
//     的心跳一直续成新鲜的；
//   - 于是 ResetRunningToPending(staleAfter) 永不命中——「心跳过期复位」
//     这条恢复路径对「同进程内失败的任务」**结构性失效**，任务永久卡
//     running 且无人标记终态（静默丢失）。
//
// 排除集（只续期在飞任务）把两件事分开了：「我在跑它」是活信号，
// 「它归我」不是。
//
// # 实现方的三条约束
//
//   - 只动 caller 传入的 taskIDs，且必须同时按 runner_id 与 status='running'
//     守卫（不得续期他实例的行，也不得把已终态的行续回新鲜）；
//   - 传入空集时**不要**当成「续期全部」——Pool 在空集时根本不会调用，
//     但实现方自守一层可以防住「空切片 = 无过滤条件」这类 SQL 拼装错误；
//   - 集大小受 Pool.N 约束（同时最多 N 个在飞任务），无需分页。
type ScopedHeartbeater interface {
	// TouchHeartbeatsFor 只续期 taskIDs 中属于本实例且在跑的任务心跳。
	TouchHeartbeatsFor(ctx context.Context, taskIDs []string) error
}

// DetailedClaimer 是 TaskQueue 的**可选加强**（类型断言探测，不改 TaskQueue
// 接口本身——实现方在仓外，往接口里加方法是破坏性变更，与 ScopedHeartbeater
// 同一道兼容性纪律，oagentkit/queue#70）：把领取时点的 attempts（重试计数）
// 透出到消费侧。TaskQueue 的三方法面拿不到它，宿主要实现「毒任务闸门」
// （重试超 N 次改走本地死信/告警）就只能直查队列内部表——接口恰好把
// attempts 藏了起来，这正是审计 issue 指出的观测面缺口。
//
// Pool 在 Queue 实现本接口时改走 detailed claim，attempts 随 claimed 日志
// 落盘（毒任务的重复领取在运维侧可见）；未实现时走原三方法路径，行为不变。
//
// 参考实现：sqlqueue.Store.ClaimNextPendingDetailed（attempts 含本次领取：
// 首次领取 = 1，失联复位一轮后重领 = 3）。重试上限与死信终态见 sqlqueue 的
// WithMaxAttempts / StatusDeadLetter。
type DetailedClaimer interface {
	// ClaimNextPendingDetailed 原子抢占下一个 pending 任务并返回其 attempts。
	// 语义与 ClaimNextPending 完全一致（同一原子守卫），仅多透出计数；
	// ok=false 时 attempts 无意义（实现方应返回 0）。
	ClaimNextPendingDetailed(ctx context.Context) (taskID string, attempts int, ok bool, err error)
}

// Pool worker 池。
type Pool struct {
	Queue TaskQueue
	// Run 单任务执行体。
	Run func(ctx context.Context, taskID string) error
	N   int
	Log logx.Logger
	// ClaimTimeout 单次 ClaimNextPending 的挂死兜底（0 = 5 分钟缺省）。
	// Queue 是调用方实现（GORM 等），与 runTask/claim 的 panic 隔离同一不变量：
	// 外部代码异常不得让 worker 永久僵死——超时按 claim 失败退避重试。
	ClaimTimeout time.Duration
	// HeartbeatInterval 心跳周期（0 = 15s 缺省，即 HeartbeatInterval）。
	// 必须 ≪ StaleAfter（量化建议 ≥5×）：一次 GC 停顿/网络抖动错过一个心跳
	// 周期，running 任务就会被误判失联重置 → 另一副本接手 → 同一任务双跑。
	// Start 对「HeartbeatInterval >= StaleAfter」构造期 panic（与
	// NewLeaderElector 对 interval >= ttl 的处理同一道纪律，oagentkit/queue#88）。
	// Start 之后不得再改（并发读写无保护，同 Queue/Run/N）。
	HeartbeatInterval time.Duration
	// StaleAfter 失联判定阈值（0 = 90s 缺省，即 StaleRunningAfter）。必须 >
	// 单任务的正常执行时长上限——任务执行超过 staleAfter 且心跳同步失败时，
	// 重置会在任务仍在跑时发生（长 LLM 调用、大批量导出、跨网段部署的宿主
	// 必须调大它；此前写死 90s 不可配，宿主只能 fork，queue#88）。
	// Start 之后不得再改。
	StaleAfter time.Duration

	inflightMu sync.Mutex     // 保护 inflight
	inflight   map[string]int // 本进程正在执行的任务 → 在飞执行体引用计数（心跳续期集，见 ScopedHeartbeater）
	// liveWorkers 尚未退出的 worker goroutine 数（atomic）。只在停机超时
	// 分支里被读——「还有几个没退出」是那条 Warn 唯一能给出的硬信息。
	liveWorkers atomic.Int32

	mu         sync.Mutex // 保护 start/stop 生命周期状态
	started    bool
	stopped    bool // Close 置位：单次生命周期（二次 Start 与 Close 后 Start 都 no-op）
	loopCtx    context.Context
	runCtx     context.Context
	hbCtx      context.Context // 心跳独立于 loopCtx：排空窗口内任务仍需续期
	cancelLoop context.CancelFunc
	cancelRun  context.CancelFunc
	cancelHB   context.CancelFunc
	done       chan struct{} // 全部 worker 退出后关闭
	hbDone     chan struct{} // 心跳 goroutine 退出后关闭
	closeOnce  sync.Once     // Close 幂等门；closeErr 记录首次有效停机的结果供重复调用取回
	closeErr   error
}

func (p *Pool) logger() logx.Logger {
	if isNilLogger(p.Log) {
		// 组件名取 AGENTS.md「日志」条与 matrix-tools/modules.json loggingRule
		// 的字面值 oagentkit-queue（#121），与 LeaderElector 默认 logger 同源；
		// worker 细分由事件名（agentkit.worker.*）与结构化字段承载。
		return logx.Delegating("oagentkit-queue")
	}
	return p.Log
}

// Start 启动 N 个常驻 worker（重复调用为 no-op——字段不重置、旧 goroutine 不泄漏）。
//
// 比值闸门（HeartbeatInterval >= StaleAfter）panic 后 Pool 保持**未启动**：
// 闸门在置 started 之前判定，且锁经 defer 释放（oagentkit/queue#97）——
// 修复前手工配对的 Unlock 被 panic 跳过，互斥量永久泄漏（Start/Close 全部
// 卡死，优雅停机永不返回），started 又已置位（再次 Start 只会静默 no-op），
// 注释承诺的「修好字段还能再次 Start」两条都不成立。
func (p *Pool) Start(ctx context.Context) {
	// nil ctx 兜底（queue#224）：必须在置 started 之前归一，否则 panic 后留下坏池。
	ctx = ctxOrBackground(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		// 二次 Start 静默 no-op 是文档化契约——留观测面供误重启排查
		//（第九轮审计速赢：Close 后 Start 同样落此分支，reason 区分形态）
		p.logger().Warn("agentkit.worker.start_ignored", "reason", "already_started")
		return
	}
	if p.stopped {
		// Close 后 Start：单次生命周期契约（字段不重置、旧 goroutine 已收）——
		// 需要重启应构造新 Pool（工厂语义，v2 若开）
		p.logger().Warn("agentkit.worker.start_ignored", "reason", "stopped_pool_not_restartable")
		return
	}
	if p.N <= 0 {
		p.N = 1
	}
	// 心跳参数归一（0 = 缺省）+ 比值闸门（oagentkit/queue#88）：心跳周期不短于
	// 失联阈值时，运行中的任务在两次心跳之间就会被判失联复位——另一副本接手
	// 即双跑，且全程零报错。与 NewLeaderElector 对 interval >= ttl 的处理同一道
	// 构造期纪律（窗口出现在换主/复位那一刻，事后无法区分「正常复位」与「误判」）。
	// 闸门在置 started **之前**判定（oagentkit/queue#97）：panic 后 Pool 未
	// 启动，修好字段还能再次 Start——置位先于闸门时，panic 后 started=true
	// 把重试 Start 吞成 already_started 的静默 no-op。
	hbInterval := p.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = HeartbeatInterval
	}
	staleAfter := p.StaleAfter
	if staleAfter <= 0 {
		staleAfter = StaleRunningAfter
	}
	if hbInterval >= staleAfter {
		panic(fmt.Sprintf("worker: Pool HeartbeatInterval 必须小于 StaleAfter（HeartbeatInterval=%v StaleAfter=%v）——心跳周期不短于失联阈值时，运行中的任务会在两次心跳之间被误判失联复位，另一副本接手即双跑（oagentkit/queue#88）", hbInterval, staleAfter))
	}
	p.started = true
	p.loopCtx, p.cancelLoop = context.WithCancel(ctx)
	p.runCtx, p.cancelRun = context.WithCancel(ctx)
	p.hbCtx, p.cancelHB = context.WithCancel(ctx)
	p.done = make(chan struct{})
	p.hbDone = make(chan struct{})
	p.inflightMu.Lock()
	p.inflight = make(map[string]int, p.N)
	p.inflightMu.Unlock()
	p.liveWorkers.Store(int32(p.N))
	var wg sync.WaitGroup
	for i := range p.N {
		wg.Add(1)
		// worker 循环体 panic = 该 worker 死亡、池静默减员——panic 汇报收编
		// 进组件 logger（与 claim_failed/task_panic 同一观测面；旧 async.GoSafe
		// 走全局兜底，组件视角不可见）
		p.panicRunner("agentkit.worker.loop_panic").GoSafe(func() {
			defer wg.Done()
			defer p.liveWorkers.Add(-1)
			p.loop(p.loopCtx, p.runCtx, i)
		})
	}
	async.GoSafe(func() {
		wg.Wait()
		close(p.done)
	})
	// 心跳循环收编 concurrency/loop（ctx 感知 + 忙时丢 tick + 单轮 panic 收编
	// + 停机排水）；FirstDelay 对齐旧 ticker 节拍（首跑在首个 interval 后）。
	// 心跳独立等待：Close 在任务排空后才停心跳（在途任务的心跳不能先死），
	// 故不与 worker 同 wg——done 关闭不依赖心跳退出
	hbLoop := loop.Run(p.hbCtx, loop.Config{
		Interval:   hbInterval,
		FirstDelay: hbInterval,
		Name:       "agentkit.worker.heartbeat",
	}, func(ctx context.Context) {
		// 两个调用各自限时，互不挤占；并行跑——原先串行时 resetStale 慢
		// 会把心跳挤出周期，本实例任务被对端误判过期。探测 goroutine 与
		// claim/run 同等 panic 隔离（探测死一个不能打死本实例全部心跳）
		var probeWg sync.WaitGroup
		probeWg.Add(2)
		async.GoSafe(func() { defer probeWg.Done(); p.heartbeat() })
		async.GoSafe(func() { defer probeWg.Done(); p.resetStale() })
		probeWg.Wait()
	})
	async.GoWithContext(p.hbCtx, func(ctx context.Context) {
		defer close(p.hbDone)
		hbLoop.Wait() // 停机排水：在飞轮次跑完
	})
	p.logger().Info("agentkit.worker.started", "workers", p.N)
}

// heartbeat 续期本实例心跳（panic 隔离 + 限时，骨架见 guardedCall）。
//
// Queue 实现 ScopedHeartbeater 时按本进程在飞任务集续期（空集直接跳过，
// 不发无过滤条件的 UPDATE）；否则退回盲续 TouchRunningHeartbeats——
// 那条路径下「panic 任务靠心跳过期复位」不成立，见 ScopedHeartbeater 文档。
func (p *Pool) heartbeat() {
	sh, scoped := p.Queue.(ScopedHeartbeater)
	if !scoped {
		_ = p.guardedCall("agentkit.worker.heartbeat_panic", "agentkit.worker.heartbeat_failed",
			p.Queue.TouchRunningHeartbeats)
		return
	}
	ids := p.inflightSnapshot()
	if len(ids) == 0 {
		// 无在飞任务：不调用。盲续在这里恰好是「把已失败任务续活」的那一步，
		// 所以「没事可续」必须是**不发语句**而不是「发一条全量续期」。
		return
	}
	_ = p.guardedCall("agentkit.worker.heartbeat_panic", "agentkit.worker.heartbeat_failed",
		func(ctx context.Context) error { return sh.TouchHeartbeatsFor(ctx, ids) })
}

// trackStart 把任务登记进续期集（claim 成功后、Run 之前调用）。
//
// 引用计数而非集合：同一 taskID 可能在本进程内重叠执行（重试、接管后
// 立即重领、stale 复位重领），先退出者不得把仍在运行的执行体一起移出
// 续期集，否则其心跳/租约停止续期而被饿死（oagentkit/queue#208）。
func (p *Pool) trackStart(taskID string) {
	p.inflightMu.Lock()
	if p.inflight == nil { // 未经 Start 直接驱动 loop 的用法（测试/自实现）兜底
		p.inflight = make(map[string]int)
	}
	p.inflight[taskID]++
	p.inflightMu.Unlock()
}

// trackDone 把本执行体移出续期集（runTask 返回后无条件调用——成功/报错/
// panic 三种收尾都要移出，否则恢复契约对它不成立）：引用计数减到 0 才真正
// 删除，重叠执行体全部退出后任务才失联复位（oagentkit/queue#208）。
func (p *Pool) trackDone(taskID string) {
	p.inflightMu.Lock()
	if n := p.inflight[taskID]; n > 1 {
		p.inflight[taskID] = n - 1
	} else {
		delete(p.inflight, taskID)
	}
	p.inflightMu.Unlock()
}

// inflightSnapshot 取续期集的稳定快照（排序：日志与 SQL 参数顺序可复现）。
func (p *Pool) inflightSnapshot() []string {
	p.inflightMu.Lock()
	ids := slices.Sorted(maps.Keys(p.inflight))
	p.inflightMu.Unlock()
	return ids
}

// runTracked 登记 → 执行 → 注销。defer 保证 panic 路径也注销（runTask 已
// 自隔离 panic，这里是不依赖其实现的兜底）。
func (p *Pool) runTracked(runCtx context.Context, id int, taskID string) {
	p.trackStart(taskID)
	defer p.trackDone(taskID)
	p.runTask(runCtx, id, taskID)
}

// resetStale ResetRunningToPending（panic 隔离 + 限时，骨架见 guardedCall）。
// 阈值取 Pool.StaleAfter（0 = StaleRunningAfter 缺省，oagentkit/queue#88）——
// 与心跳周期的比值约束见 Start 的构造期闸门与 TaskQueue doc。
func (p *Pool) resetStale() {
	staleAfter := p.StaleAfter
	if staleAfter <= 0 {
		staleAfter = StaleRunningAfter
	}
	var n int64
	_ = p.guardedCall("agentkit.worker.stale_reset_panic", "agentkit.worker.stale_reset_failed",
		func(ctx context.Context) error {
			var err error
			n, err = p.Queue.ResetRunningToPending(ctx, staleAfter)
			return err
		})
	if n > 0 {
		p.logger().Warn("agentkit.worker.stale_running_reset", "count", n,
			"stale_after", staleAfter.String())
	}
}

// noopPanicReport panic 汇报职责在调用方路径的站点用（claim：loop 的
// claim_failed 日志已含 worker id 与错误文案）——Handler 置空抑制全局
// PanicHandler 的 stderr 兜底，库形态消费方不接 SetPanicHandler 的纪律延续。
var noopPanicReport async.PanicHandler = func(context.Context, any, []byte) {}

// panicRunner 站点专属 panic 收编（async.Runner，concurrency#12/#13 落地后
// 回收手搓 recover）：Handler 把 panic 值与栈路由到组件 logger 的站点专属
// 消息键——v0.15.4 裁定的结构化观测面得以保留，且手搓 recover 时代丢失的
// panic 栈现在随日志落盘。Runner 是值类型（一个 Handler 字段），按调用点
// 构造零成本；panic 同时收编为 *async.PanicError 返回，errors.As 可取。
func (p *Pool) panicRunner(panicLog string) async.Runner {
	return async.Runner{Handler: func(ctx context.Context, r any, stack []byte) {
		p.logger().Error(panicLog, "panic", r, "stack", string(stack))
	}}
}

// guardedCall 守护队列调用的统一骨架：panic 隔离（记 panicLog，含栈）+
// queueCallTimeout 独立限时 ctx + 失败 Warn（failLog）。Queue 是调用方实现（GORM 等），
// panic 若穿透会杀死心跳 goroutine——本实例全部在途任务心跳停止 → 90s 后被
// 对端复位重跑（静默双跑），故与 claim/runTask 同等隔离。
func (p *Pool) guardedCall(panicLog, failLog string, fn func(ctx context.Context) error) error {
	err := p.panicRunner(panicLog).RunSafeErr(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), queueCallTimeout)
		defer cancel()
		return fn(ctx)
	})
	if pe, ok := errors.AsType[*async.PanicError](err); ok {
		// 文案与手搓 recover 版逐字一致（panic 值入文案；栈已随 Handler 落日志）
		return fmt.Errorf("worker: queue panic: %v", pe.Value)
	}
	if err != nil {
		p.logger().Warn(failLog, logx.ErrKey, err.Error())
	}
	return err
}

// ErrWorkersStuck Close 硬取消后仍有 worker 未在 hardExitTimeout 内退出
// （Run 不理会 ctx 的最终形态）。Close 返回包裹它的 error，调用方 errors.Is
// 判定后应按「goroutine 泄漏」处置——本 Pool 无法再等，goroutine 仍在运行。
var ErrWorkersStuck = errors.New("worker: 硬取消后仍有 worker 未退出")

// Close 两阶段停机：取消领取循环 → 等 ctx（排空期间心跳继续续期）→ ctx 结束
// （deadline 到期或调用方取消）后硬取消在途执行 → 停心跳。幂等。未启动时调用
// 为 no-op 返回 nil（不消耗停机状态——Close 在 Start 之前误调用后，真正的
// Close 依然有效）。
//
// 排空时限经 ctx 编码（context.WithTimeout）；ctx 无 deadline 时排空窗口不设
// 上限。返回值是首次有效调用的结果（重复调用返回同一结果，不重跑停机）：
// 干净停机 nil；硬取消后 worker 未在 hardExitTimeout 内退出返回包裹
// [ErrWorkersStuck] 的 error——泄漏的 goroutine 没有救回来的路径，留痕之外
// 再把结果交给调用方，让「停机不干净」成为返回值而不是一条日志。
func (p *Pool) Close(ctx context.Context) error {
	// nil ctx 兜底（queue#224）：select 会求值 ctx.Done()。
	ctx = ctxOrBackground(ctx)
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	cancelLoop, cancelRun, cancelHB, done, hbDone, log, workers :=
		p.cancelLoop, p.cancelRun, p.cancelHB, p.done, p.hbDone, p.logger(), p.N
	p.mu.Unlock()

	p.closeOnce.Do(func() {
		cancelLoop()
		select {
		case <-done:
		case <-ctx.Done():
			log.Warn("agentkit.worker.stop_drain_deadline",
				"action", "排空时限已到，硬取消在途任务")
			cancelRun()
			select {
			case <-done:
			case <-time.After(hardExitTimeout):
				// 静默遗弃是这里最坏的选项：worker 卡在不理会 ctx 的 Run 里，
				// Close 却照样置 stopped 并打 Info，运维读到的是「干净停机」。
				// 状态位仍置（Pool 单次生命周期，closeOnce 已消耗——泄漏的
				// goroutine 没有救回来的路径），所以留痕+返回值是唯一诚实的做法。
				p.closeErr = fmt.Errorf("%w: %d/%d workers 未退出（Run 不理会 ctx？），本 Pool 已标记 stopped，这些 goroutine 仍在运行",
					ErrWorkersStuck, p.liveWorkers.Load(), workers)
				log.Warn("agentkit.worker.stop_exit_timeout",
					"stuck_workers", p.liveWorkers.Load(),
					"workers", workers,
					"waited", hardExitTimeout.String(),
					"action", "worker 未在硬取消后退出（Run 不理会 ctx？），本 Pool 已标记 stopped，这些 goroutine 仍在运行")
			}
		}
		// 干净排空路径同样取消 runCtx（oagentkit/queue#193）：此前 cancelRun
		// 只存在于「排空超时→硬取消」分支，正常停机后 runCtx 永不取消——宿主
		// 父级上残留悬挂的 context watcher / children 登记随 Pool 生命周期累积。
		// 此处 worker 已全部退出（done 关闭）或已硬取消，幂等调用无副作用。
		cancelRun()
		// 心跳最后停：排空窗口内（含硬取消后的收尾）在途任务仍需续期，
		// 提前停会让对端按 StaleRunningAfter 复位仍在执行的任务造成双跑
		cancelHB()
		select {
		case <-hbDone:
		case <-time.After(hardExitTimeout): // 心跳调用各自限时 5s，兜底不悬挂
			log.Warn("agentkit.worker.stop_heartbeat_timeout",
				"waited", hardExitTimeout.String(),
				"action", "心跳循环未退出，其 goroutine 仍在运行")
		}
		p.mu.Lock()
		p.stopped = true
		p.mu.Unlock()
		log.Info("agentkit.worker.stopped")
	})
	return p.closeErr
}

func (p *Pool) loop(loopCtx, runCtx context.Context, id int) {
	for {
		select {
		case <-loopCtx.Done():
			return
		default:
		}
		taskID, attempts, ok, err := p.claim(loopCtx)
		if err != nil {
			if loopCtx.Err() != nil {
				return
			}
			p.logger().Error("agentkit.worker.claim_failed", "worker", id, logx.ErrKey, err.Error())
			sleepCtx(loopCtx, time.Second)
			continue
		}
		if !ok {
			sleepCtx(loopCtx, 500*time.Millisecond)
			continue
		}
		// attempts 仅在 Queue 实现 DetailedClaimer 时 > 0（queue#70）：
		// 毒任务的重复领取凭这个字段在 claimed 日志里现形
		kv := []any{"worker", id, "task", taskID}
		if attempts > 0 {
			kv = append(kv, "attempts", attempts)
		}
		p.logger().Info("agentkit.worker.claimed", kv...)
		p.runTracked(runCtx, id, taskID)
	}
}

// claim ClaimNextPending 的 panic 隔离包装（async.Runner 收编手搓 recover）：
// Queue 是调用方实现（GORM 等），panic 若穿透会杀死该 worker goroutine——池
// 静默减员（与 runTask 隔离同一不变量）。恢复后按 claim 失败路径退避重试。
// 挂死经 ClaimTimeout 兜底。
//
// Queue 实现 DetailedClaimer 时改走 detailed claim（queue#70），attempts 随
// 返回值透出（普通实现 attempts=0，行为不变）。
func (p *Pool) claim(ctx context.Context) (taskID string, attempts int, ok bool, err error) {
	err = async.Runner{Handler: noopPanicReport}.RunSafeErr(func() error {
		timeout := p.ClaimTimeout
		if timeout <= 0 {
			timeout = 5 * time.Minute
		}
		cctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if dc, detailed := p.Queue.(DetailedClaimer); detailed {
			taskID, attempts, ok, err = dc.ClaimNextPendingDetailed(cctx)
		} else {
			taskID, ok, err = p.Queue.ClaimNextPending(cctx)
		}
		return err
	})
	if pe, ok := errors.AsType[*async.PanicError](err); ok {
		err = fmt.Errorf("worker: queue panic: %v", pe.Value)
	}
	return taskID, attempts, ok, err
}

// runTask 单任务执行（panic 隔离，async.Runner 收编手搓 recover）：任务 panic
// 只损失该任务——worker 存活继续拉取；不隔离则 panic 杀死整个 loop goroutine，
// 池静默减员。
//
// 恢复契约（「任务由 StaleRunningAfter 心跳过期机制复位重跑」）**只在 Queue
// 实现 ScopedHeartbeater 时成立**：盲续实现会把这个已退出任务的
// heartbeat_at 一直续成新鲜的，reset 永不命中（oagentkit/queue#42）。
// 调用点在 runTracked 里，它负责把任务移出续期集。
func (p *Pool) runTask(runCtx context.Context, id int, taskID string) {
	err := async.Runner{Handler: func(ctx context.Context, r any, stack []byte) {
		p.logger().Error("agentkit.worker.task_panic", "worker", id, "task", taskID,
			"panic", r, "stack", string(stack))
	}}.RunSafeErr(func() error { return p.Run(runCtx, taskID) })
	if err != nil {
		if _, ok := errors.AsType[*async.PanicError](err); !ok { // panic 已随 Handler 落 task_panic 日志
			p.logger().Error("agentkit.worker.run_error", "worker", id, "task", taskID, logx.ErrKey, err.Error())
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
