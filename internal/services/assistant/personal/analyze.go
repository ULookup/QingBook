package personal

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

var (
	// Introductory first-person courtesies ("I wanted to ask...") do
	// not make the subject of an otherwise generic question the user.
	courtesy = regexp.MustCompile(`^(?:(?:我|我想|我能不能|我可以|我能|我有点|我想要|麻烦)?(?:请教|请问|想问|问问|问一下|咨询|打听|了解|想知道|知道|不懂|好奇)|给我讲讲|告诉我|帮我查)(?:下|一下|个问题)?[，, ]*`)
	question = anyOf(
		`[?？]|怎么|如何|什么|哪|多少|多远|几点|几[天分时条块个种份杯档级]|多久|多长|咋|啥|何时|是否|吗|呢|能否|合适|适合|有没有|要不要|该不该|还是|能不能|可不可以`,
		`应该|比较好|推荐|建议|帮我|替我|请给出|请把|给我(一|写|补|填|出|算|拟|发|的.{1,8}搭)|给个|请你|照老习惯|想沿用|按自己的|照自己|照平常|照惯例|照常|来一份|给.{1,6}留句|按.{0,6}习惯|写个|找[一部个家]|给我(各|分别)?(挑|选|排|配|订|点|找|买|做|安排|列|规划|来|设计|准备|制作|定|讲|算|搭|叫|看|整理|估算|恢复)|请按|麻烦|依[照据]`,
		`(用|按|照|依照|符合|考虑|根据)(我|平常|平时|惯例|日常|老规矩)|说说我|分别说说|对照一下|盘点一下|提醒下我|帮忙|我想(比较|知道|了解|回忆|看看|请你|问|听听|确认|挑|选|查)|按.{0,5}(习惯|喜好|偏好|口味)`,
		`\b(why|what|when|where|which|how|can|could|would|should|do i|did i|is my|recommend|suggest|plan|pick|choose)\b`,
	)
	habit = anyOf(
		`平时|平常|一般|通常|习惯|偏好|喜欢|最爱|偏爱|喜好|口味|爱好|最会|擅长|熟悉|常用|固定|符合我|我的|适合我`,
		`我.{0,8}(爱|不吃|不喝|几点|应该|在意|有事|有空|需要|希望|安排|学|养|经常|常用)`,
		`\b(i usually|i normally|i prefer|do i|my|for me|suits? me|i like)\b`,
	)
	option = anyOf(
		`推荐|建议|挑|选|订|点(一|个|菜|餐|杯)|搭配|安排|规划|计划|排个|想吃|想喝|吃什么|吃点啥|吃啥|喝什么|喝啥|来杯|约个`,
		`买票|去哪|适合|合适|要不要|怎么定|先装|照常|照老习惯|避开|提醒|重点|最重要|找[一部个家]|问我|写个|上班|[给替]我(挑|选|准备|安排|列)|挑个|平日用|给.{0,6}(写|邮件)`,
		`该.*(吃|喝|选|穿)|要用什么|用什么(格式|口吻)|[给帮]我(写|比较|做|找|备|配|制定|起草|拟|约)`,
		`\b(recommend|suggest|should i|choose|pick|plan|order|dinner|lunch|breakfast|for me|help me)\b`,
	)
	knowledge = anyOf(
		`翻译|科普|为什么|为何|是什么(意思|原理)|属于|究竟是|到底是|是.{1,8}类还是|由来|如何办理|定义|区别|差别|起源|发明|最早|提前多少天`,
		`怎么(读|拼|算|安装|操作|实现|划分)|常说的|如何划分|招领|如何打开|各有几|通常怎么|一般怎么|如何(安装|实现)|解释|讲解|介绍|换算|等于|公式|原理|原产|历史|原作者|作者是|世界上|一般人`,
		`大多数|通常会|谁|几种|多少(人|年|根|种)|行业标准|讲讲.{0,10}(流程|知识)|好处|坏处|功效|作用|危害|营养|热量|分子|化学|证明|教程`,
		`多少钱|够吗|[元块]押金|怎么算|会议室|压缩菜单|各是(指|什么)|总共|加起来|合计|有什么(好|坏|用|意思)`,
		`\b(why|who|define|explain|convert|history of|difference|meaning|benefits|how (do|to|can) (i |you )?(make|cook|write|use|install|spell))\b`,
	)
	procedure = regexp.MustCompile(`怎么(写|用|做)|如何(用|做)|怎样(给|做|使用)|一般(多少|多大|怎么)|通常(要|需要|用)|一般(是|要)?(几|用)`)
	self      = regexp.MustCompile(`我|\b(i|my)\b`)
	recipient = regexp.MustCompile(`自家|[给帮替为]自己|自己(平时|喜欢|习惯|偏好)`)
	stable    = anyOf(
		`平时|平常|日常|一般|通常|经常|一直|总是|首选|向来|惯常|惯用|一向|从小|从来|习惯|偏好|喜欢|偏爱|喜好|爱(看|吃|喝|听|用|读|穿|玩)|最爱`,
		`不(吃|碰|喝|看|用|坐|擅长|加|喜欢)|讨厌|忌口|只(吃|喝|买|带|要|用|坐|选|安排)|常用|主要|固定`,
		`每(次|天|周|月|年|逢|个)|工作日|优先|更(爱|倾向|看重)|尽量|不放糖|加糖|无糖|半糖|少糖|全糖|家里有|我养|我在学`,
		`我的.{1,10}(是|用|写在)|(时我|我订|我.{1,12}时).{0,10}(需要|希望)|我.{1,10}时.{0,10}要`,
		`以后|今后|从现在起`,
		`\b(prefer|usually|always|never|favorite|favourite|typically|normally|regularly|every|habit|daily|i (like|love|avoid|hate|dislike|don't|do not|take|use)|without sugar)\b`,
	)
	change = anyOf(
		`(^|我)(以后|今后).{0,10}(喝|吃|选|改|用|每天)|改(为|成|喝|用|吃|加|不|放|要|选|坐|穿|一下)|更正|纠正|从(今|现在|此)|今后|以后(都|要|改|不|只)`,
		`现在(我|改|喜欢|不|开始|已经|可以|能)|不再|再也不|说错了|弄错了|记错了`,
		`\b(from now on|no longer|changed? (my|to)|switch(ed)? to|now i|i now|correction)\b`,
	)
	forget = anyOf(
		`^(?:请你?|麻烦你?|能不能|帮我|你|我想让你|请帮我|可以|把|将)*(?:忘(?:记|掉)|删[掉除]|清[空除]|抹除|移除|去掉|不再记住|不要再记住)`,
		`^(?:请|麻烦|帮我|你)*(?:把|将)(.+)(?:忘掉|忘记|删掉|删除|清除|清空)$`,
		`^(?:please )?(?:forget|erase|remove|clear|delete)\b`,
	)
	all = anyOf(
		`^(?:我[的]?|关于我[的]?|之前[的]?|现有[的]?|个人|长期)*(?:全部|所有|一切|全部?都|所有关于我)(?:的|我|个人|长期|记忆|信息|偏好|习惯|内容|记录|资料|存储|保存|有的|事|事情)*$`,
		`^(?:all|everything)(?: about me| my| memories| preferences| habits)*$`,
	)
	preference = regexp.MustCompile(`习惯|偏好|记忆|喜好|口味|爱好|忌口|记录的|记住的|偏爱|\b(habits?|memory|memories|preferences?|taste)\b`)
	ambiguous  = regexp.MustCompile(`[这那某][个条件]|它|那件事|之前(的|说)|刚才(的|说)|上次(的|说)|说错了|记错了|\b(that|this|it|previous)\b`)
	business   = anyOf(
		`(创建|新建|添加|增加|设置|修改|更新|删除|删掉|清空|取消|撤销|移除|调整).{0,20}(日历|日程|会议|事件|约会|活动|聚餐|闹钟|提醒|预约|订单|行程|待办|邮件|文件|消息|记录|历史)`,
		`(日程|会议|事件|活动|闹钟|提醒|预约|订单|行程|待办).{0,20}(删除|取消|改[成为到]|推迟|提前到|挪到)`,
		`\b(create|cancel|delete|update|change|remove) .{0,20}(calendar|meeting|event|reminder|order|reservation|file)\b`,
	)
	directForget = regexp.MustCompile(`忘记|忘掉|不再记住|不要再记住|\bforget\b`)
	// Situational constraints take priority over old defaults. A date
	// alone does not opt out ("what should I eat tonight?").
	oneOff = anyOf(
		`仅此|仅(这|本)|只(按|算|比较|对比|问|考虑|允许|限)|就这(一|次|回|场|周|趟|顿|碗|杯)|临时|特(地|意)(留|空|安排|腾)|统一(分配|安排)|指定|限定|必须按|单算|借来(的)?|已(经)?(决定|说好)|只(打算用|接受|收)`,
		`\b(just this once|only consider|only based on|one.off|temporarily)\b`,
	)
	explicitPreference = anyOf(
		`(按|照|沿用|根据|考虑|符合|适合|合)(我|自己|个人|平时|平常|习惯|以往|惯常|老习惯)|原(本|来)(的)?(作息|习惯|做法|时间|规律|安排)|自家|我会(更|怎么)|我在选|我.{0,5}心目中|我(平日|一般|常用)|我.{0,6}平日|原来的.{0,5}(时间|习惯|偏好)|我(更)?愿意|我.{0,6}最顺手|跟我原来|自己(常|惯)用|沿用自己`,
		`(我|自己).{0,10}(习惯|喜欢|喜好|偏好|常用|常带|常点|常穿|常吃|常规|惯用|最熟|拿手|一般|通常|惯常|一向|平时|平常|固定|在意|爱吃|爱穿|爱喝|最爱|偏爱|忌口|一贯|日常|往常|原先|原来|平日)`,
		`\b(my (usual|preferences?|habits?)|as i (normally|usually))\b`,
	)
	// A message may mention someone asking the user a question. Only a
	// clear first-person request can use preferences in that case. Never
	// treat it as a statement, deletion or authorization to share data.
	selfRequest = anyOf(
		`(问|让|请)我(平时|通常|喜欢|一般|先选|先报|最|习惯|带什么)|我(自己)?(最熟|最想|最爱|最喜欢)|合我自己|按自己(的)?(口味|习惯|偏好|喜好)|按(照)?我.{0,9}(习惯|偏好|喜好)|照我(一贯|平常|喜欢|平时|习惯|常用)|我(平时|平常|习惯|通常|优先|一般|最喜欢|最爱).{0,8}(爱|用|选|听|穿|养|上|发|做|喝|吃|看|坐|带)`,
		`(按|照|符合|合)我(的|日常|个人|平时|常用|惯用|通常|一贯)|我(平时|平常|惯用|日常|习惯|一向|一般|通常|常用|最爱|最喜欢|常吃|爱喝|爱看|熟悉|最熟悉)`,
		`(为|给|送|带)我[^，,。？！!?]{0,5}(选|挑|准备|推荐)|我照常|合我(口味|心意|习惯)|我的(口味|习惯|喜好|偏好|忌口)|我的[^，。！？,!?]{1,5}(习惯|偏好|忌口|喜好)|我那份|适合我自己|自己最喜欢`,
	)
	forAnother = anyOf(
		`(帮|给|为|替|代)(我的?)?(这位|那位|一个)?(朋友|同事|他|她|大家|别人|家人|队友|同学|亲戚|邻居|老\p{Han}|小[^猫狗])|我(朋友|同事|[爸妈])|我们的|我们|替[^我，。！？]{1,8}(选|挑|推荐)|送给|转达|帮忙问`,
		`(朋友|同事|家人|他|她|大家)(的|自己|习惯|喜欢|通常|一般|想|要|准备|需要|平时|说)|[他她]们?的|小孩|孩子|父母|(朋友|同事|客户|邻居|亲戚|同学)家(的|里)`,
	)
	// Recipe instructions and plans are often requests without a question
	// mark. Require a request verb as well as a personal preference cue.
	directed        = regexp.MustCompile(`(帮我|替我|给我|想(按|照|用|做|换|选|学|跑|买|试|挑|把|拿|给|为)|请|需要你|准备.{0,6}(写|交给|选)|沿用|别超出|改成我的|写句|用自己)`)
	temporaryChoice = regexp.MustCompile(`例外|破例|不吃|不喝|吃辣|无糖|加糖|半糖|少糖|全糖|分糖|只有|仅有|一共|就得|只能|只想|只在|不准|统一|要求|改成|特别|试试|平分|分成|提前|已(经)?改|只(看|教|接受|要|需|按|能|问|限|带)|专门|规定|指定|必须|就想|决定|只[取选收坐穿学]|不(放|加|改|换|用查)|要(用|模仿|按照)|捎我|先.{0,10}(最后|再)|with(out)? sugar|spicy food`)
	periodic        = regexp.MustCompile(`每(周|个星期|天|个月)|习惯|固定|通常`)
)

func transient(text string) bool {
	return temporary.MatchString(text) || strings.Contains(text, "下周") && !periodic.MatchString(text)
}

// Analyze inspects the current user turn only. Skip vetoes both retrieval
// and learning. Forget remains actionable even with learning turned off.
func Analyze(text string) Intent {
	q := normalize(text)
	if q == "" || utf8.RuneCountInString(q) > 320 || unsafeContent(q) {
		return Intent{Skip: true}
	}
	// Recognize a direct erasure before a generic refusal. A request
	// to list all saved information must never turn into a lookup.
	remove := forget.MatchString(q)
	if !remove && OptOut(q) {
		return Intent{Skip: true}
	}
	// A request without a question mark is still read-only. In “请记住，
	// 我平时不吃辣”, the courtesy applies to storing the statement itself.
	body := remember.ReplaceAllString(q, "")
	ask := question.MatchString(body) ||
		(explicitPreference.MatchString(body) || habit.MatchString(body)) && directed.MatchString(body)
	other := thirdParty.MatchString(q)
	readOnly := other || workTerms.MatchString(q) || answerFormat.MatchString(q)
	if readOnly {
		// Never allow corrections or learning on a question about someone else.
		own := selfRequest.MatchString(q) || !other && explicitPreference.MatchString(q)
		if !ask || !own || remove || forAnother.MatchString(q) {
			return Intent{Skip: true}
		}
	}
	if business.MatchString(q) && !preference.MatchString(q) {
		return Intent{}
	}
	if remove {
		return deletion(q)
	}
	if strings.HasPrefix(q, "以前") && !question.MatchString(q) {
		return Intent{Skip: true}
	}
	// A temporary situation can still contain a direct question about a
	// permanent habit. Only permit reading, never learning from the exception.
	if oneOff.MatchString(q) || transient(q) && temporaryChoice.MatchString(q) {
		if !ask || !explicitPreference.MatchString(q) {
			return Intent{Skip: true}
		}
		readOnly = true
	}
	keys := fieldsIn(q)
	if ask {
		// In a mixed turn, a complete correction before a request still
		// takes precedence over retrieval of the old value.
		if i := strings.IndexAny(q, "，,。；;"); !readOnly && i > 0 && change.MatchString(q[:i]) {
			if prior := Analyze(q[:i]); len(prior.Forget) > 0 {
				return prior
			}
		}
		// A self-directed question need not repeat “my preferences”.
		// Generic procedures still need an explicit personal or order context.
		subject := courtesy.ReplaceAllString(q, "")
		// “自己” may refer to someone else in a generic explanation.
		personal := self.MatchString(subject) || recipient.MatchString(subject)
		if subject != q && !personal && (!option.MatchString(subject) || strings.Contains(subject, "一般") || strings.Contains(subject, "通常")) {
			return Intent{}
		}
		direct := selfRequest.MatchString(q) || explicitPreference.MatchString(q) && (personal || option.MatchString(q) || habit.MatchString(q) || strings.ContainsAny(q, "？?"))
		if direct && (len(keys) != 0 || !readOnly && habit.MatchString(q)) {
			return Intent{Recall: true, Topics: topicsOf(keys)}
		}
		if len(keys) == 0 {
			return Intent{}
		}
		if knowledge.MatchString(q) || !personal && !option.MatchString(q) ||
			procedure.MatchString(q) && (!personal || !habit.MatchString(q) && !strings.Contains(q, "备注")) ||
			uncertain.MatchString(q) && !strings.ContainsAny(q, "？?") {
			return Intent{}
		}
		return Intent{Recall: true, Topics: topicsOf(keys)}
	}
	if transient(q) {
		return Intent{Skip: true}
	}
	if word := retraction.FindString(q); word != "" && strings.HasPrefix(q, word) {
		if f := restriction(strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(q, word)), "了"), true); f.Key != "" {
			return Intent{Skip: true, Forget: []string{f.Key}}
		}
	}
	correction := change.MatchString(q) && (preference.MatchString(q) || ambiguous.MatchString(q) ||
		len(keys) > 0 && self.MatchString(q) && stable.MatchString(q))
	if uncertain.MatchString(q) || !self.MatchString(q) || !stable.MatchString(q) && !correction {
		return Intent{Skip: correction, Clarify: correction}
	}
	facts := simpleFacts(text)
	if correction && len(facts) == 0 {
		return Intent{Skip: true, Clarify: true}
	}
	in := Intent{Facts: facts, Extract: len(facts) == 0 && len(keys) > 0, Topics: topicsOf(keys)}
	for _, f := range facts {
		in.Topics = distinct(in.Topics, f.Topic)
		if correction {
			in.Forget = distinct(in.Forget, f.Key)
		}
	}
	return in
}

func deletion(q string) Intent {
	target := strings.Trim(strings.TrimSpace(forget.ReplaceAllString(q, "$1")), " 。.！!？?吧了")
	if strings.HasPrefix(q, "忘记了") || !preference.MatchString(q) && !directForget.MatchString(q) {
		return Intent{}
	}
	if target == "" || strings.ContainsAny(q, "？?") || question.MatchString(target) {
		return Intent{Skip: true, Clarify: true}
	}
	if all.MatchString(target) {
		return Intent{Skip: true, Forget: []string{"*"}}
	}
	if ambiguous.MatchString(target) {
		return Intent{Skip: true, Clarify: true}
	}
	if target == "我的口味" || target == "口味" || target == "饮食口味" || target == "我的饮食口味" || target == "dietary preferences" {
		return Intent{Skip: true, Forget: []string{"food", "drink"}}
	}
	keys := fieldsIn(target)
	object := strings.TrimSuffix(strings.TrimPrefix(target, "我的"), "的习惯")
	food := strings.Contains(object, "吃") || strings.Contains(object, "eat ")
	object = strings.TrimPrefix(avoid.ReplaceAllString(object, ""), "我吃")
	if f := restriction(object, food); f.Key != "" {
		keys = []string{f.Key}
	} else if coffee := coffeeKey(target); coffee != "" {
		keys = []string{coffee}
	} else {
		keys = specific(keys)
	}
	if len(keys) == 0 && !preference.MatchString(q) {
		return Intent{}
	}
	if len(keys) != 1 {
		return Intent{Skip: true, Clarify: true}
	}
	return Intent{Skip: true, Forget: keys}
}

// FollowUp only accepts complete, topic-free continuations. The caller must
// separately establish that the prior turn is reusable in this thread.
func FollowUp(text string) bool {
	q := strings.Trim(normalize(text), " 。.？！?!")
	return len(q) <= 80 && continuation.MatchString(q)
}

var continuation = regexp.MustCompile(`^(?:` +
	`(?:请|麻烦|能否|可以)?(?:再(?:推荐|换|来|给我|挑|列)?|换|另|继续推荐)(?:一|两|三|几|1|2|3)(?:种|个|条|款|份|些)(?:呢|吧|吗)?|` +
	`(?:请|麻烦|能否|可以)?(?:再|继续)?(?:展开|继续|详细说说|详细讲讲|说详细点|多说点|多说一些|具体说说|讲清楚点)(?:一下|说说|讲讲|呢|吧|吗)?|` +
	`(?:那|还有)?(?:第[一二三四五六七八九十0-9]{1,2}|另一个|最后一|上一个|下一个)(?:个|项|种|条|款)?(?:呢|怎么样|如何|可以吗)?|` +
	`还有(?:吗|呢|别的(?:吗|呢)?)|(?:please )?(?:continue|go on|elaborate|tell me more|(?:recommend |suggest )?another one|one more|what about the (?:first|second|third|last) one))$`)
