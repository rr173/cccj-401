# 自动分拣带容错换轨模拟（逻辑滚轴刻度，无实际硬件）

离散事件模拟一条带扫码点、转辙口、分拣端点的自动分拣带，验证支带故障、
断网、回执丢失、节点崩溃重启下的换轨正确性。时间只有整数 tick（逻辑刻度），
物理袋的移动被建模为未来 tick 的事件，**不接任何实际硬件**。

在分拣流程之上，本仓库新增了**装车场排车与封车子系统**（`src/loading.py`）：
袋在原分拣带成功落架到分馆架后，装车台按优先级贪心排车、输出可按停靠顺序
卸货的装车单，支持扫码装车、封车前卸袋、装到一半/卸袋后重新排车、按操作
编号幂等重送，以及 WAL 冷启动恢复实际进度、有效装车单和封车清单。

## 运行

```bash
cd src
python3 -I scenario.py            # 端到端分拣故障场景 + 20 项断言（建议在干净 ../data 上运行）
python3 -I test_main_recovery.py  # 主台冷启动重放恢复 + 10 项断言（自行清空 ../data）
python3 -I loading_demo.py        # 排车/堵单/卸袋/重排/装齐/封车可复跑示例 + 59 项断言
python3 -I test_loading.py        # 排车子系统规则/幂等/恢复验收 + 43 项断言（WAL 用临时目录）
python3 -I recall_demo.py         # 到馆召回：开袋登记/重叠核查/召回/借还/并发顺序 + 65 项断言
python3 -I test_recall.py         # 召回服务规则/推断/矛盾拒绝/重启/并发审计/CLI + 89 项断言（临时目录）
python3 -I recall_cli.py board    # 召回服务本地命令行入口（默认读 ../data_recall/RECALL/wal.jsonl）
python3 -I repat_demo.py          # 异地还书/返库：离线凭条/乱序挂起/返库再借/重送旧凭据 + 42 项断言
python3 -I test_repatriation.py   # 返库服务拒收矩阵/幂等/召回不解除/重启/并发/CLI + 63 项断言（临时目录）
python3 -I repat_cli.py board     # 异地还书返库本地命令行入口（默认读 ../data_repat/ 下四方 WAL）
```

`-I` 隔离模式运行；原分拣各节点的 WAL 在 `../data/<节点>/wal.jsonl`
（`test_main_recovery.py` 会先清空 `../data`）。装车示例使用独立的
`../data_loading/`（每次运行先整体清空重建；其下 `LOADING/` 是装车台 WAL，
`sort/<节点>/` 是示例复用的原分拣流程 WAL），与 `../data` 完全隔离，
可从任意工作目录重复运行。异地还书示例使用独立的 `../data_repat/`（每次
运行清空重建；其下 `CENTER/` 是中心 WAL，`DESK-<分馆>/`、`SHUTTLE-<班车>/`、
`HOME-<分馆>/` 是柜台/班车/所属馆各自的独立 WAL，四方互不读写）。

## 拓扑

```
喂包口 -> M(扫码点) -> S1(转辙口) --DIR_A--> EA(端点/架A1，故障旧支带)
                                  \-DIR_B--> EB(端点/架B1，新支带)
喂包口 -> Mc(扫码点)-> Sc(转辙口) --DIR_C--> EC(端点/架C1，无关支带)
```

## 核心设计如何对应每条需求

| 需求 | 实现机制 |
| --- | --- |
| 两个端点不能共享存储 | 每个节点只打开 `data/<自己>/wal.jsonl`，追加式 WAL + fsync；节点间无共享文件、无共享内存 |
| 任何一袋只关联一个有效分拣结果 | 端点本地写一次（重复物理到达走 `DUP_IGNORE`）；主台 `_commit_result` 写一次提交，第二个不同结果直接抛 `InvariantViolation` |
| 断网后迟到的「已实际通过转辙口」报告 | 转辙口先落盘 `DIVERT` 再外报；重启/重连后 `replay_outbox` 按原事件序号重发，主台按 `(source, event_seq)` 幂等去重 |
| 新路在节点收到后即可用 | `RouteInstall` 先持久化再生效并回 Ack；未 Ack 进主台持久 outbox，每 2 tick 重发 |
| 换轨回执标明三类袋 | `SWITCH_RECEIPT` 固定输出 `confirmed`（已过）/ `possible_old`（仍可能持旧指令通过哪些转辙口）/ `manual`（不能核实，人接管），另附 `held_rerouteable` |
| 无法联系的转辙口若可能执行原指令，不得假定安全 | 无持久通过证据前，相关袋只能进 `possible_old` 或 `manual`，绝不进 `confirmed`，并立即 `fenced` 禁止重派 |
| 只有确认未过转辙口且被持久扣住的袋才能换新路 | `reroute_held` 强制校验 `held_at` 与 `not fenced`，否则抛异常 |
| 无关支带继续接收新袋 | 网络分区只作用于故障侧节点集合；B6 经独立的 Mc/Sc/EC 全程正常落架 C1 |
| 原带离线时永久拒绝超授权范围的袋 | 端点 `EpochFence` 抬升 `min_epoch`/授权架；拒绝事件落盘，重启重放后仍生效；同袋再到只记 `DUP_IGNORE` |
| 转辙口层的旧指令防护 | 世代栅栏（fencing epoch）：世代2路由 `fence_old=True` 后，持世代1令牌的袋在 S1 被 `DIVERT_REJECT` 拨入人工支线；过期路由安装被持久拒绝 |

## 场景覆盖的案例

- **B1/B3**：换轨期间已在旧支带，通过 S1 与 EA 分拣的报告在断网中丢弃；
  EA 崩溃重启后重放 WAL 补发，主台各只提交一次 A1，绝不重派到第二个架。
- **B4**：已实际通过 S1 但报告丢失，断网期间只能列入「仍可能持旧指令
  通过 S1」；网络恢复迟到证据到达后才转入 confirmed。
- **B2**：故障时仍在前一点 M，被本地全扣并持久化；主台拿到扣住证据后
  才派世代2新路，经 S1/DIR_B 到 EB 落架 B1。
- **B5**：无新令牌，持旧世代1令牌在 S1 被栅栏拒绝，拨人工支线，永不重派。
- **B6**：无关 C 支带，全程不受故障影响。
- **X9**：越授权范围袋在 EB 被持久拒绝，重复到达只拒一次（永久性）。

## 排车与封车（装车场新增子系统）

`loading.py` 是一个独立的事件溯源装车台（`LoadingYard`），不经过分拣网络、
不接设备；它通过 `landed(bag_id)` 回调消费原分拣主台的成功落架事实
（示例里接 `MainStation.bags[bid]["result"] == SORTED`）。原分拣流程
（`main.py`/`nodes.py`/`network.py`）一行未改，`loading_demo.py` 直接复用
`Sim/Network/Scanner/Switch/Endpoint/MainStation` 把演示袋真的送过分拣带、
拿到唯一 `SORTED` 提交后才开始排车。

### 领域模型与关键不变量

- **订单 `Order`**：单号、优先级（正整数，**数值越小优先级越高**，P1 最高）、
  目的分馆、一组必须同车交付的袋号、逐袋正整数重量。登记时强校验：袋号不能
  同时属于两张**未交付**订单（封车清单交付后订单退出，袋号可再用）。
- **车辆 `TruckSpec`**：车号、依次停靠且不重复的分馆序列、总限重、各货道
  容量（一袋一位）。
- **货道 = 单端装卸的栈**：`stacks[车][道]` 是 list，下标 0 为最里侧（深端），
  末尾为最外侧（车门端）。装车扫码把袋放到「指定货道的最外侧」= `append`
  （新袋成为新的最外侧）；卸袋只能取「任一货道最外侧的袋」= `pop`，且扫码
  袋必须等于当前最外侧。
- **卸货顺序约束（LIFO）**：车按 `stops` 依次停靠。为使某馆袋到站时可直接
  取出、不必搬走后续馆的袋，每条货道的装袋顺序（里→外）其停靠序号必须
  单调不增——**最晚停靠馆的袋最先装（在里），最先停靠馆的袋最后装（在外）**。
  排车求解器在分配货道时把它建成「锚点最外侧停靠序号 = 该道新袋的序号
  上限」约束，封车时再对实物栈复核一次。
- **齐套闸门**：只有订单全部袋都有成功落架结果，订单才进入排车候选
  （`eligible_orders`）；未齐套订单在装车单里单列「尚未具备排车条件」。
- **贪心纳入规则**：候选订单按 `(优先级升序, 单号自然升序)` 处理；每单做一次
  「已纳入集合 + 本单」的整单可行性回溯求解（订单→车的整单原子分配 +
  车→货道装箱，含限重/容量/LIFO），只要存在安排就必须纳入；放不下的订单
  带原因码（`WEIGHT`/`CAPACITY`/`LIFO_ORDER`/`NO_STOP`…）进入等待列表。
  每次排车都从当前实物锚点重新求解，因此**前面订单尚未装车的安排可以全部
  改变**。
- **实物锚点与换车钉扎**：已装入的袋固定在原车/原货道/原位置，并继续占用
  容量与重量；某订单只要还有已装袋在某车上，其全部余袋（含被卸下又待装的
  袋）在后续排车中被钉在这辆车；只有该单所有已装袋都卸下后，钉扎才消失、
  才可换车。即使某单暂时装不齐，车上已有袋始终占位。
- **卸袋即重排**：`unload_bag` 成功 pop 后自动签发下一 revision 装车单，
  旧 revision 的未装指令随之失效；`current_plan` 永远是最新有效装车单。
- **封车以实物为准**：`seal_truck` 检查车上每个「有袋在车」的订单是否整单
  装齐（缺袋即 `SealRejected`，不落事件、不占操作号），并复核实物 LIFO
  顺序；完全未开始装的订单不阻拦封车，留给下一车。成功后产出 `SealManifest`：
  按停车次序给出每馆可直接取出的袋号（货道内按最外侧→里侧）、对应订单、
  各货道封存排列与总重；封存车与订单退出后续排车与求解。
- **幂等与持久化**：`load_bag/unload_bag/seal_truck` 都带 `op_id`；首次成功
  写 `BAG_LOADED/BAG_UNLOADED/TRUCK_SEALED`（及 `ORDER_REGISTERED/
  TRUCK_REGISTERED/PLAN_ISSUED`）到装车台自己的 `data_loading/LOADING/
  wal.jsonl`，并在内存 `op_index` 登记。同编号重送先查 WAL 去重表、校验
  载荷一致后返回首次回执，绝不重复改实物；载荷不一致或编号挪用给别的操作
  直接报错。新建 `LoadingYard` 重放 WAL 即恢复：订单/车辆、各车各道实物
  栈、最新有效装车单（revision）、全部封车清单、操作去重表。

### 需求 → 实现对照

| 需求 | 实现位置 / 机制 |
| --- | --- |
| 订单四要素 + 同车袋组 + 袋号不属两张未交付订单 + 正整数重量 | `loading.Order` 校验、`LoadingYard.register_order` 唯一性（`delivered_order_ids` 除外） |
| 全部袋成功落架后才可纳入 | `LoadingYard.eligible_orders` + `landed` 回调接 `MainStation` 的 `RESULT/SORTED` |
| 车辆：车号/不重复停靠/限重/各道容量 | `loading.TruckSpec/LaneSpec` 校验与 `TRUCK_REGISTERED` 持久化 |
| 单端装卸、一袋一位、到站直接取袋 | 栈式 `stacks`（append/pop）+ `_pack_truck` 的停靠序号单调约束 + 封车实物复核 |
| 优先级→单号贪心，能安排就必须纳入，可改未装安排 | `LoadingYard.plan` + `solve_assignment` 回溯（每次从锚点全量重解） |
| 装车单给出各车各道装袋顺序与等待订单 | `Plan.sequences`（里→外扫码序）、`Plan.waiting` 原因码、`LoadingYard.sheet_text`；`delivery_sheet_text` 另把计划换算成按停车次序的卸货视图 |
| 扫码与当前单相符并放到最外侧 | `load_bag` 校验车/道/袋/该道下一装袋位，再 append |
| 已装袋占位、同单余袋只能同车、全卸下才可换车 | 锚点栈进求解器；`order_anchor_truck` 钉扎；卸空后钉扎自然消失 |
| 封车前只能卸最外侧袋；卸后必须重排 | `unload_bag` 校验 `stack[-1]==bag`，pop 后自动 `plan()` 升 revision |
| 封车按实物校验、未齐拒绝、未开始可留下一车 | `seal_truck` 完整性 + LIFO 校验，失败抛 `SealRejected` 且不写事件 |
| 封车清单按停车次序列实装袋/订单，封存退出 | `SealManifest/StopDelivery`（`manifest_text`）；求解器排除 `sealed_trucks`，排车排除已交付订单 |
| 操作编号重送不重复改状态 | `op_id` + WAL `op_index`，进程内与重启后均幂等（测试覆盖三类操作） |
| 重启保留进度/有效装车单/封车清单 | `LoadingYard._rebuild` 全量事件溯源；`test_loading.py` 与 demo 阶段 3/8 两次重启验证 |
| 保留原分拣流程 | 未改原有模块；demo 与新测试复用原 `MainStation`/节点/网络/WAL |

### 可复跑示例演示了什么

`python3 -I loading_demo.py`（每次清空 `../data_loading`，末尾 59 项断言）
用一组刻意设计的数据逼出题目要求的两个关键情节：

- **有空位却因卸货顺序无法接单**：T-01 停 `A→B→C`，L1×3、L2×2、限重 100；
  rev1 单把 `c1(C)→b1(B)→a1(A)` 装入 L1（里→外）、`a2(A)` 装入 L2。
  班组按单装好这 4 袋后，T-01 剩 1 个货位、实重 70/100 有余量；新订单
  O-104（P4→C，袋 `c2`，5kg）落架后 rev2 重排：L2 唯一空位在最外侧
  A 馆袋 `a2` 之外，C 馆（第 3 停）袋放进去会挡住第 1 停 A 馆的袋，L1 已满
  → O-104 以 `LIFO_ORDER` 原因等待下一次排车（另有只停 `A→B` 的 T-02，
  根本不服务 C 馆）。
- **实物卸下 → 重排 → 装齐 → 封车**：值班员扫码卸下 L2 最外侧的 `a2`
  （同操作号重送验证幂等），自动签发 rev3：L2 改为里→外 `c2(C)→a2(A)`，
  远站先装在里、近站后装在外；此时封车因 O-101 还差 `a2` 被拒；按 rev3
  装齐 `c2/a2`（含操作号重送）后封车成功，清单为
  `A: a1@L1, a2@L2 / B: b1@L1 / C: c1@L1, c2@L2`，总重 75kg。
  脚本中途两次重启装车台，核对栈进度、rev3 有效装车单、封车清单与操作
  去重表全部恢复，跨重启重送封车编号仍只产生一条 `TRUCK_SEALED`。

`python3 -I test_loading.py`（43 项，临时 WAL 目录）另覆盖：登记校验与
袋号唯一性、落架齐套闸门、优先级/同级单号贪心与容量取舍、LIFO 装序、
三类操作幂等与冷启动恢复、部分装载钉车、未开始订单留待下一车、限重拒绝、
整单跨货道同车、封存车退出排车。

## 到馆后的召回服务（`recall.py`）

在分拣与封车流程之上新增的**分馆到馆召回子系统**：配送车把封车清单上的
运输袋送到分馆后，馆员可能把几袋书倒在同一张工作台贴本馆条码，只保留
每袋原有册数。某袋被召回时，服务台按「全部资料下仍可能的归属」决定管控，
回答三个问题：哪些书必须停止外借（在馆→扣留）、哪些已借出要联系读者
（外借→待联系并显示借阅人）、新核查能放行哪些书。`recall.py` 是独立
事件溯源服务（自己的 `data_recall/RECALL/wal.jsonl`），**不修改**原有
分拣/装车模块；`recall_demo.py` 直接复用 `loading.LoadingYard` 封出的真实
`SealManifest`（并真的把上游袋送过分拣带）作为召回对象。

### 领域模型与关键不变量

- **袋的全局标识 = `(封车清单号 manifest_id, 袋号 bag_id)`**。召回服务
  通过 `register_manifest` / `import_seal_manifest(SealManifest)` /
  `import_loading_yard(LoadingYard)` 知道清单；清单每个停靠馆下列出本馆
  应取出的袋（来自封车清单 `stops_detail`）。
- **开袋登记 `open_registration(reg_id, branch, bags, counts, barcodes)`**：
  提交收货馆、与袋对齐的正整数册数、本批系统内唯一条码。强校验：
  一次登记 **≤16 册**；`sum(counts) == len(barcodes)`；条码批内/跨登记
  全局唯一；每个袋必须在已知清单中且**清单为它列出的收货馆 == 登记馆**
  （否则 `BranchMismatch`）；每个 `(清单号,袋号)` **只能登记一次**
  （`BagAlreadyRegistered`）；登记号/操作号幂等。
- **归属 CSP**：登记时每册恰好属于其中一袋但归属未知。变量是条码，域是
  登记内的袋；硬约束是各袋精确册数（配额和=条码数）。
- **核查记录 `add_verification(record_id, reg_id, bag, group, k)`**：
  补交一条「指定条码组 `S` 中恰有 `k` 册来自指定袋」的基数等式
  （`0 ≤ k ≤ |S|`，组与袋都必须属于该登记）。新记录先与**全部已接受
  记录 + 袋册数**一起做可满足性求解；矛盾则抛 `VerificationContradiction`，
  **整笔拒绝、不写 WAL、不改内存**，原有管控继续有效。
- **推断引擎 `analyze_theory`**：n≤16，按固定条码顺序做记忆化回溯
  （状态 `(已分配位, 各袋已用配额, 各核查已满足计数)` + 剩余可满足区间
  剪枝），再沿所有能到达可行叶的转移前向收集每个条码在**所有解**中
  可能落入的袋集合 `possible[b]`；不枚举可能多达 n! 的归属排列。
  - `possible[b] == {g}` ⇒ 条码 **确定来自袋 g**；
  - `g ∈ possible[b]` 且不唯一 ⇒ **仍有可能来自袋 g**。
- **召回 `recall_bag(manifest_id, bag_id)`** 针对清单中的某一袋，可早于
  开袋登记（召回本身不改变归属理论）。`recall_view` 对未登记袋返回
  `UNREGISTERED`；登记后给出该袋的 `definite` / `possible` 两个条码集。
- **管控口径是可能性（求并集）**：对登记 R 的已召回袋集合 Q，条码 b
  受控当且仅当 `possible[b] ∩ Q ≠ ∅`——只要存在一种符合全部资料的归属
  让它来自任一已召回袋，就拦住新借出（`LoanBlocked`）。核查只能收缩
  可行集，因此证据一旦把 b 从所有已召回袋的可能集合中排除，管控**自动
  解除**；借阅事实（`LOAN_ISSUED/BOOK_RETURNED`）原样保留。
- **借还**：`loan_book(barcode, reader_id, op_id=None)` 校验条码已登记、
  无未还借阅（`AlreadyLoaned`）、当前不受控；成功写 `LOAN_ISSUED`
  （回执带 WAL `wal_seq`）。被拒借出写 `LOAN_DENIED` 审计
  （`RECALL_CONTROL/ALREADY_LOANED/UNKNOWN_BARCODE` + 管控袋）后抛异常。
  `return_book(barcode)` 不看管控状态、照常关闭未还借阅；归还后该书按
  当前推断重新归类：仍受控→看板「扣留」，已排除→回馆可借。
- **看板**：`board_text()` / `affected_books()` 把每册分为
  `DETAIN`（在馆扣留）/ `CONTACT`（外借待联系，带 `borrower`）/
  `FREE`（含证据自动解除者，若仍在借则带借阅人说明事实保留）；
  `detain_list()` / `contact_list()` / `released_list()` 供程序消费。
- **同一处理顺序**：服务台一把 `threading.RLock` 把「校验—决策—WAL
  append」串成全局串行段，WAL 事件 `seq` 即全序；所有命令（含并发线程）
  都按这个顺序观察状态。`audit_wal_events(events)` 重放任意 RECALL WAL
  前缀，独立重算每条 `LOAN_ISSUED/LOAN_DENIED/BOOK_RETURNED` 在当时
  顺序下是否合法，返回 `ok` 与逐条 `checks`（demo 阶段 8 与测试第 5 节
  用真实线程压测并审计）。
- **持久化与幂等**：清单导入、登记、核查、召回、借出、归还与拒绝审计都
  追加到 `DurableLog("RECALL", <root>)/wal.jsonl`（先 fsync 再改内存）；
  新建 `RecallDesk` 重放即恢复清单/登记/核查/召回/未还借阅/`op_index`，
  推断结论由事件重新计算。所有写命令支持可选 `op_id`，同编号重送校验
  载荷一致后返回首次回执（进程内与跨重启均幂等）；业务自然键
  （reg_id/record_id/袋键）也各自唯一。

### 需求 → 实现对照

| 需求 | 实现位置 / 机制 |
| --- | --- |
| 袋由清单号+袋号标识、只能清单收货馆登记、每袋一次 | `RecallDesk.register_manifest/import_seal_manifest`、`open_registration` 的 `branch_of` 授权与 `reg_by_bagkey` 唯一校验 |
| 登记四要素 + ≤16 册 + 册数和=条码数 + 条码系统唯一 | `open_registration` 全部强校验（`MAX_BOOKS_PER_REGISTRATION=16`、`barcode_reg` 全局索引） |
| 每册恰属一袋、登记时归属未知 | 精确配额 CSP + `analyze_theory` 全解可能集 |
| 补交「组中恰 k 册来自指定袋」核查 | `add_verification`（基数等式 `(mask, bag_j, k)`） |
| 全部记录与册数同时成立；矛盾整笔拒绝、管控继续 | 接受前整体 `analyze_theory` 试解；失败抛 `VerificationContradiction`，不 append、不改状态 |
| 召回可早于登记；清单区分未登记/确定/可能 | `recall_bag` 不要求登记；`recall_view` 的 `UNREGISTERED` 与 `Analysis.bag_barcodes` 三类划分 |
| 存在任一可行归属来自已召回袋即拦新借 | `control_state` 的 `possible[i] ∩ recalled_indices`；`loan_book` 抛 `LoanBlocked` + `LOAN_DENIED` 审计 |
| 按条码借读者、同册至多一笔未还 | `open_loans` 字典 + `AlreadyLoaned`；`LOAN_ISSUED/BOOK_RETURNED` 事件重建 |
| 变动后在馆→扣留、外借→待联系带借阅人 | `affected_books/detain_list/contact_list/board_text` |
| 归还照常；仍受影响归还后转扣留 | `return_book` 不查管控；归还后由派生状态归入 DETAIN（demo 阶段 6 演示 b05/b08） |
| 证据排除所有召回袋后自动解除、借阅事实保留 | 核查收缩可能集后 `released` 变化回执 + `released_list`（含在借者借阅人）；借还事件不删不改 |
| 并发借出与召回/核查对应同一处理顺序 | 全局 RLock 串行化 + WAL seq 全序 + `audit_wal_events` 前缀重放核验；demo 6 线程、test 并发节 |
| 成功资料与借还状态重启生效 | RECALL WAL 事件溯源 `_rebuild`；test 第 4 节跨重启断言与 op 重放 |
| 保留分拣/封车流程 | 未改 `main.py/nodes.py/network.py/loading.py`；demo 复用真实分拣带与 `LoadingYard` 封车产物 |
| 本地可调用入口 | `recall_cli.py`（manifest/open/verify/recall/loan/return/board/status/audit 子命令，退出码 0/2/3） |
| 可复跑示例演示重叠核查共同影响召回与归还变化 | `recall_demo.py`（每次清空 `../data_recall`，65 项断言，连跑稳定） |

### 可复跑示例演示了什么

`python3 -I recall_demo.py`（每次清空 `../data_recall`，末尾 65 项断言；
已连续 3 次复跑全绿）先用原分拣带把 `BA/BB/BC/BD/BX` 五袋真的送过
M→S1→EA/EB 落架，再用 `LoadingYard` 排车、扫码、封出 M1
（`SEAL-T-RC1-SEAL-RC-1`：甲馆 BA/BB/BC、乙馆 BD）与 M2
（`SEAL-T-RC2-SEAL-RC-2`：甲馆 BX）。召回故事用 10 册条码 b01..b10、
袋册数 BA=4 / BB=3（召回）/ BC=3 刻意逼出题目要求的两个情节：

- **重叠核查共同影响召回**：召回 BB 后 10 册全可能受控；V-01
  （`{b01..b04}` 中 BA=4）先把 b01..b04 确定到非召回的 BA 而放行；
  V-02（`{b05,b06,b07,b08}` 中 BB=2）与 V-03
  （`{b07,b08,b09,b10}` 中 BB=2）共享 `{b07,b08}`，联合配额推出
  「(b05,b06)/(b07,b08)/(b09,b10) 每对恰一册在 BB」；矛盾记录 V-X
  （`{b05,b09,b10}` 中 BB=0）被整笔拒绝且管控不变；V-04
  （`{b05,b06,b07}` 中 BB=1）与前述重叠资料合流，才把 **b08 逼成
  确定来自 BB**、把 **b07 逼成确定来自 BC 而自动放行**，b05/b06、
  b09/b10 仍成对可能。
- **归还后清单变化**：召回时 b01→林小夏、b05→陈默、b08→周雨三笔
  在借（待联系）。证据放行 b01 后其待联系标记自动消失、借阅事实保留；
  林归还 b01 → 正常回馆并可再借给孙可；陈默归还仍可能召回的 b05、
  周雨归还确定召回的 b08 → 两册先后从「待联系」转入「扣留」，待联系
  清零；再借 b05/b08 仍被拦，放行的 b07/b01 可新借。
- 另演示 M2/BX **召回先于登记**（看板 `UNREGISTERED` → 登记
  REG-002 后 x01/x02 确定召回）、6 线程并发竞争的真实串行顺序与
  WAL 审计、召回台重启恢复、以及 `recall_cli.py board/audit` 读同一
  WAL 的本地入口。

`python3 -I test_recall.py`（89 项，WAL 全在临时目录）另覆盖：推断引擎
边界（配额/基数/不可满足）、登记校验矩阵与越馆/重复袋/条码唯一、核查
矛盾原子性、重叠推导、召回视图三态、借还与管控联动、重启与 op 幂等、
多线程并发审计、与真实 `SealManifest`/`LoadingYard` 的集成、CLI 子进程
端到端。

### 命令行入口

```bash
# 所有命令共享 <root>/RECALL/wal.jsonl（默认 ../data_recall），每次调用新进程重放
python3 -I recall_cli.py --root /tmp/rc manifest add --id M1 \
    --deliver A:BA,BB,BC --deliver B:BD
python3 -I recall_cli.py --root /tmp/rc open --reg R1 --branch A \
    --bag M1:BA:4 --bag M1:BB:3 --bag M1:BC:3 \
    --barcodes b01,b02,b03,b04,b05,b06,b07,b08,b09,b10
python3 -I recall_cli.py --root /tmp/rc recall --manifest M1 --bag BB --reason 批次召回
python3 -I recall_cli.py --root /tmp/rc verify --reg R1 --id V1 --bag M1:BA \
    --group b01,b02,b03,b04 --count 4
python3 -I recall_cli.py --root /tmp/rc loan --barcode b05 --reader R1002
python3 -I recall_cli.py --root /tmp/rc return --barcode b05
python3 -I recall_cli.py --root /tmp/rc board     # 召回清单 + 扣留/待联系/解除看板
python3 -I recall_cli.py --root /tmp/rc audit     # 重放 WAL 核对全部借出决策顺序
```

`manifest add --json manifest.json` 还可直接导入 `SealManifest.to_dict()`
形状的清单文件（含 `stops_detail`）。业务拒绝退出码 2，IO/JSON 错误 3。

## 异地还书与返库服务（`repatriation.py`）

在召回服务之上新增的**跨馆还书与返库子系统**：读者把书还到异地馆时，
异地馆可能连不上中心，但仍要接下实物并给读者归还凭条；随后由馆际班车
把书送回书的**所属馆**验收。馆员要能办结原借阅、追查手上这本书还在
实物链的哪一环，并在所属馆实际收书后重新出借。仍然全部是逻辑模拟、
不接设备，也**不修改**任何原有模块。

### 参与方与存储隔离

四个参与方各自只打开**自己目录**下的追加式 WAL，任何一方都不能读写
别人的存储（每个对象只持有自己的 `DurableLog`）：

| 参与方 | 节点目录 | 职责 |
| --- | --- | --- |
| 中心 `ReturnCenter` | `CENTER/` | 书目/授权登记、发借阅、汇聚报告、推进实物状态机 |
| 异地柜台 `BranchCounter` | `DESK-<分馆>/` | 离线也能凭借出回执扫码开异地归还凭条、办普通归还 |
| 馆际班车 `Shuttle` | `SHUTTLE-<班车>/` | 从柜台接书出接运凭据 |
| 所属馆 `HomeBranch` | `HOME-<分馆>/` | 从班车验收收书出收书凭据 |

`actor_id` 是中心授权的经办方身份（按 `DESK/SHUTTLE/HOME` 三类角色核验），
柜台/所属馆另有物理 `branch_id`（与书的所属馆比较，判定有没有权收书）。

### 凭据链与「同一册、同一笔借阅、同一次返库」

每条交接链绑定同一 `barcode`、同一 `loan_id` 与同一次返库 `return_id`
（= 柜台归还凭条号，是整条链的锚点），凭据显式关联上一环 `prev_receipt`：

```
柜台归还凭条 RET-*（首环，prev=None）
  → 班车接运凭据 PICK-*（prev=RET-*）
    → 所属馆收书凭据 HOME-*（prev=PICK-*）
```

借出回执 `loan_id` 唯一指向某一笔借阅；同一条码的下一次借阅由中心分配
新的 `LOAN-<条码>-002`，是另一笔，旧借阅的报告无法作用于新借阅。

### 实物状态机与乱序汇聚（不依赖到达顺序）

`DESK_HELD`（异地柜台持有·待发）→ `IN_TRANSIT`（班车在途）
→ `RETURNED_HOME`（所属馆收书·返库完成）。

- 中心确认与**仍未还的原借阅**匹配的异地归还后，**立即办结该借阅**
  （`LOAN_CLOSED`），但实物仍在异地；只有三环交接齐了才算返库，
  返库完成前 `issue_loan` 抛 `BookNotHome`。
- 报告可按**任意顺序**到达：先到的下游报告写 `RETURN_REPORT_PARKED`
  挂起（连同它自身环节列入「暂缺」，不推进任何实物）；上游补齐后
  `_advance_parked` 按链不动点自动推进，写 `PARKED_REPORT_ADVANCED`，
  **不能靠到达顺序跳过交接**。
- 每一步只接受本环节经办方的报告：未授权/角色冒用抛
  `UnknownActor`/`WrongHandler`；选错原借阅 `WRONG_LOAN`、旧借阅重送
  `LOAN_CLOSED`、上一环凭据对不上 `PREV_MISMATCH`、同号凭据载荷矛盾
  `ReceiptConflict`，全部写 `REPORT_REJECTED` 审计且**保留有效链条**。
- 同一事实重送只生效一次：中心按 `(角色, 凭据号)` 幂等去重，返回
  `DUPLICATE` + 首次结论；身份字段逐字比对，上下文字段（读者/所属馆/
  经办分馆，下游先挂起时可能缺省）只在双方都有值且不一致时才判矛盾。

### 离线、重送与持久化

经办方**先把凭据落本地 WAL 再尝试上报**；离线时报告留在本地 outbox，
连不上中心也能开凭条接实物。网络恢复或关机重开后，`resend_pending()`
重送全部未传凭据，`resend_receipt(id)` 还能按号找回此前已送达的旧凭据
再确认；outbox 由本地 WAL 重放恢复。中心与各经办方都是事件溯源，
新建对象重放各自 WAL 即恢复全部报告、挂起、已办结借阅与返库状态，
跨重启重送仍幂等。

### 普通归还与召回

- 普通归还（`NORMAL_RETURN`）只用于**所属馆扫到实物**：由所属馆柜台
  办理，直接办结借阅、实物即在馆（`STAGE_HOME`），可立即再借。
- 异地柜台可以接收**召回书**；所属馆收书**不会解除召回**，返库完成后
  再借仍被 `RecallBlocked` 拦，只有显式 `lift_recall` 才能放行。
- 并发：中心一把 `RLock` 把「校验—决策—落盘」串成全局串行段，WAL 事件
  序号即全序；多线程下借阅/归还/交接/召回结果一致，乱序只产生挂起。

### 需求 → 实现对照

| 需求 | 实现位置 / 机制 |
| --- | --- |
| 四方存储隔离、不能读写彼此存储 | 各对象只持自己的 `DurableLog`；`CENTER/DESK-*/SHUTTLE-*/HOME-*` 独立目录 |
| 借出回执唯一指向一笔借阅、下次借阅是另一笔 | `issue_loan` 分配 `LOAN-<条码>-NNN`；`open_loan` 每册至多一笔 |
| 离线开归还凭条、给读者凭条 | `BranchCounter.accept_offsite_return` 先落本地 WAL，离线进 outbox |
| 班车接运/所属馆收书各出凭据并关联上一环 | `Shuttle.pickup`/`HomeBranch.receive_from_shuttle` 的 `prev_receipt` 链 |
| 只接受本环节经办方报告 | `_check_envelope` 角色授权 + `WRONG_HANDLER`/`PREV_MISMATCH` 校验 |
| 确认异地归还即办结原借阅、实物仍在异地 | `_handle_offsite` 写 `LOAN_CLOSED` 后置 `DESK_HELD` |
| 交给班车为在途、收书后才返库 | `_handle_pickup`→`IN_TRANSIT`，`_handle_home`→`RETURNED_HOME` |
| 先到下游报告等待、补齐自动推进、不跳环 | `_park` + `_advance_parked` 不动点；缺环时 `missing` 显式列出 |
| 选错借阅/交接方错误/凭据矛盾拒绝且保留链条 | `WRONG_LOAN`/`LOAN_CLOSED`/`WRONG_HANDLER`/`PREV_MISMATCH`/`ReceiptConflict` + `REPORT_REJECTED` |
| 同一事实重送只生效一次 | `(角色,凭据号)` 索引 + `_assert_same_fact`，返回 `DUPLICATE` |
| 旧借阅重送不结清新借阅/不改新一轮状态 | `_handle_offsite` 先查 `cited.closed` → `LOAN_CLOSED` |
| 普通归还用于所属馆扫实物 | `_handle_normal_return`，非所属馆 `WRONG_HANDLER` |
| 返库完成才可再借、召回收书不解除 | `BookNotHome`/`RecallBlocked`；`mark_recall`/`lift_recall` 显式处置 |
| 并发一致先后结果 | 中心全局 `RLock` + WAL 序号全序 |
| 关机重开找回未传凭据、中心接续业务 | 四方 WAL 事件溯源重放；outbox/报告索引/状态机全部重建 |

### 可复跑示例演示了什么

`python3 -I repat_demo.py`（每次清空 `../data_repat`，42 项断言，已连跑
稳定）用 b01..b04、b10 等册逼出三个关键情节：

- **收书报告先到**：所属馆收书、班车接运都在柜台异地归还之前到达 →
  先 `PARKED`（三环节全列暂缺），柜台凭条补齐后自动按链推进到返库完成。
- **借阅先办结**：柜台离线开凭条、重启找回 outbox、恢复后重送，中心
  当场办结借阅但实物仍是「异地待发」；班车、收书两环确认前再借被
  `BookNotHome` 拦，返库完成后才放出新借阅 `LOAN-b02-002`。
- **返库再借后重送旧凭据**：第二轮借阅在借时重送第一轮三方可凭据，
  只返回 `DUPLICATE`；用旧借阅号开新归还被 `LOAN_CLOSED` 拦，新借阅
  始终未还、第一轮实物状态不变。

另覆盖普通归还、召回书收书不解除召回、选错借阅/交接方/凭据矛盾的拒收
矩阵、4 线程并发的一致结果，以及全部进程关机重开后的状态接续。
`python3 -I test_repatriation.py`（63 项，WAL 全在临时目录）另覆盖六种
报告到达顺序等价、挂起不跳环、矛盾不自动推进、跨重启幂等与续号、
存储隔离审计和 CLI 子进程端到端。

### 命令行入口

```bash
# 四方 WAL 都在 <root>/ 下各自子目录，每次调用是新进程重放，可演示重启
python3 -I repat_cli.py --root /tmp/rp actor add --id DESK-B --role DESK
python3 -I repat_cli.py --root /tmp/rp actor add --id S1 --role SHUTTLE
python3 -I repat_cli.py --root /tmp/rp actor add --id HOME-A --role HOME
python3 -I repat_cli.py --root /tmp/rp book add --barcode b01 --home A
python3 -I repat_cli.py --root /tmp/rp loan --barcode b01 --reader 林小夏
# 离线开异地归还凭条（先存柜台 outbox），新进程 pending 可找回，resend 重送
python3 -I repat_cli.py --root /tmp/rp desk --desk DESK-B --branch B --offline \
    offsite --barcode b01 --loan LOAN-b01-001 --home A --receipt RET-B-001
python3 -I repat_cli.py --root /tmp/rp desk --desk DESK-B --branch B resend
python3 -I repat_cli.py --root /tmp/rp shuttle --id S1 pickup --barcode b01 \
    --loan LOAN-b01-001 --return RET-B-001 --prev RET-B-001 --home A
python3 -I repat_cli.py --root /tmp/rp home --actor HOME-A --branch A receive \
    --barcode b01 --loan LOAN-b01-001 --return RET-B-001 --prev PICK-S1-001
python3 -I repat_cli.py --root /tmp/rp board      # 返库跟踪看板 + 借阅台账
python3 -I repat_cli.py --root /tmp/rp state --barcode b01
python3 -I repat_cli.py --root /tmp/rp trip --return-id RET-B-001
python3 -I repat_cli.py --root /tmp/rp audit      # 各类报告处理结论计数
```

业务拒收退出码 2，IO/JSON 错误 3；每条命令打印 JSON 结论
（`ACCEPTED/PARKED/REJECTED/DUPLICATE` 与当前环节、暂缺确认）。

## 文件

- `storage.py` — 每节点独立目录的追加式 WAL（逻辑磁盘）
- `network.py` — 离散事件内核、消息类型、带分区/崩溃的网络
- `nodes.py` — 扫码点（本地全扣）、转辙口（世代栅栏）、端点（授权与写一次）
- `main.py` — 主台事件溯源、写一次提交、三类回执、持久 outbox 重发
- `scenario.py` — 端到端故障场景与 20 项验收
- `test_main_recovery.py` — 主台崩溃冷启动重放恢复验收
- `loading.py` — 排车/封车子系统：订单车辆模型、优先级贪心 + LIFO 整单
  可行性求解、扫码装卸、操作编号幂等、封车清单、装车台 WAL 重放恢复
- `loading_demo.py` — 排车堵单→卸袋→重排→装齐封车可复跑示例（复用原分拣
  流程）与 59 项验收，WAL 在 `../data_loading/`（运行前自动清空）
- `test_loading.py` — 排车子系统 43 项规则/幂等/恢复验收（WAL 用临时目录）
- `recall.py` — 到馆召回子系统：封车清单导入、开袋登记校验、核查基数约束、
  归属 CSP 推断（确定/可能）、召回可能性管控、借还与扣留/待联系看板、
  WAL 事件溯源恢复、并发串行顺序与 `audit_wal_events` 前缀审计、CLI 清单 JSON 载入
- `recall_cli.py` — 召回服务本地命令行入口（manifest/open/verify/recall/
  loan/return/board/status/audit），每次调用重放同一 WAL
- `recall_demo.py` — 到馆召回可复跑示例（复用原分拣+封车产出 M1/M2，
  重叠核查共同影响召回、归还后清单变化、6 线程并发审计、重启与 CLI）
  与 65 项验收，WAL 在 `../data_recall/`（运行前自动清空）
- `test_recall.py` — 召回服务 89 项推断/校验/矛盾拒绝/管控/借还/重启/
  并发审计/封车集成/CLI 验收（WAL 用临时目录）
- `repatriation.py` — 异地还书/返库子系统：四方授权与独立 WAL、唯一借阅回执、
  离线柜台凭条与 outbox 重送、班车/所属馆凭据链、乱序挂起与自动推进状态机、
  拒收矩阵、同事实幂等、旧借阅不结清新借阅、召回收书不解除、事件溯源恢复
- `repat_cli.py` — 返库服务本地命令行入口（actor/book/loan/desk/shuttle/
  home/board/state/trip/audit），中心与三方各重放自己的 WAL
- `repat_demo.py` — 异地还书返库可复跑示例（收书报告先到、借阅先办结、
  返库再借后重送旧凭据、拒收矩阵、召回、并发、重启）与 42 项验收，
  WAL 在 `../data_repat/`（运行前自动清空）
- `test_repatriation.py` — 返库服务 63 项乱序等价/挂起不跳环/拒收/幂等/
  召回/普通归还/并发/重启/存储隔离/CLI 验收（WAL 用临时目录）

数据目录：`data/<节点>/wal.jsonl` 为原分拣各节点独立 WAL；
`data_loading/LOADING/wal.jsonl` 为装车台 WAL，`data_loading/sort/<节点>/`
为装车示例中复用的分拣流程 WAL；`data_recall/RECALL/wal.jsonl` 为召回服务
WAL，`data_recall/upstream/` 为召回示例复用的分拣/封车上游 WAL，
`data_recall/race/RACE/wal.jsonl` 为并发顺序审计现场；
`data_repat/CENTER/wal.jsonl` 为返库中心 WAL，`data_repat/DESK-*`、
`data_repat/SHUTTLE-*`、`data_repat/HOME-*` 为柜台/班车/所属馆各自独立 WAL
（均为模拟产物，可随时删除或由脚本重建）。
