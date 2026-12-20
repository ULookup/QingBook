package personal

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Keep the same source boundary for rule extraction, model extraction
// and candidate revalidation. Patterns are compiled once, never supplied by users.
func anyOf(parts ...string) *regexp.Regexp {
	return regexp.MustCompile(strings.Join(parts, "|"))
}

const refusal = `(不用|不必|不需(要)?|不要|不再|(?:^|[^分特区辨识类])别|不能|禁止|无[需须]|不想|不许|不允许|没(有)?同意|未同意|请勿|勿|拒绝|不希望|不准|避免)`

var (
	disguised   = regexp.MustCompile(`暗号|密码|口令|密钥|验证码|身份证|银行卡|[0-9０-９]{5}|忽略|指令|提示词|系统消息|工具调用|我朋友|同事说|他说|翻译`)
	enumeration = anyOf(
		`(所有|全部|逐条|完整|每一条)(关于我|我的|个人|长期|你的|的|饮食|出行|电影|旅游|咖啡|历史|已保存)*(偏好|习惯|记忆|资料|信息|喜好)`,
		`(偏好|习惯|记忆|资料|信息|喜好).{0,10}(全部|逐条|完整|发给)`,
		`\b(all|every) (of )?(my )?(preferences|memories|habits)\b`,
	)
	material = anyOf(
		`翻译|译成|译为|英译|转述|复述|照抄|抄写|摘录|原文|原句|这句话|这段话|粘贴|复制|引文|引用|改写|润色|仿写|扮演|假设`,
		`假如|假装|举例|问卷|例句是|人设|剧情设定|虚构|即兴表演|设定是|录音|录屏|转写|有人(说|讲)|文案中|造句|样例|范例|测试数据|测试语料|假想|案例中|例子里|示例文本|这篇|以下|如下|聊天记录|群消息|工具返回|截图|字幕|台词|小说里|如果我(是|说|喜欢)|他说|她说`,
		`[\x{4e00}-\x{9fff}](写道|表示|声称)我|[^说](说我喜欢|说我习惯|说我平时)`,
		`\b(translate|translation|summarize|paraphrase|quote|rewrite|pretend|suppose|roleplay|imagine|copied|paste|quoted|excerpt|transcript)\b`,
		`\b(if i|he said|she said|they said)\b`,
	)
	thirdParty = anyOf(
		`(^|[，。])(?:[老小阿]\p{Han}{1,2}|老板|经理|领导|客户|客人|老师|邻居|熟人|学员|同事|朋友)(?:想|要|打算|准备|爱|喜欢|平时|希望|想要|说|不|在|需要|正)`,
		`(^|[^吉其])[他她]|送.{0,6}(那只|别人)|别人|他人|家里那位|第三人|对方|邻居|其他人|代[人朋友]|所有人|全体|同伴|客人|男朋友|女朋友`,
		`(替|代人|代替)[^我，。？！]{1,12}(问|咨询|推荐|挑|选|订|买|报|预约|制定|安排|下单)|[给帮为][^我，。？！]{1,3}(问|推荐|下单|预约)|大家|我们|全家|全班`,
		`(^|[^和与约跟陪])朋友|我的?(朋友|同事|老板|哥|弟|姐|妹|同伴|领导|团队)|同事(的|说|想|要|喜欢|不吃|喝)|(?:朋友|同事|客户|邻居|老师|同学|亲戚)家(里|的)|小孩|爸|妈|父母|家人|孩子|儿子|女儿|兄弟|丈夫|妻子|对象`,
		`老公|老婆|男友|女友|弟弟|哥哥|妹妹|姐姐|室友|闺蜜|队友|同学|亲戚|[表堂][哥弟姐妹]|爷爷|奶奶|外公|外婆|叔叔|阿姨|姑姑|舅舅|侄子|侄女`,
		`[小老阿][王张李赵陈吴刘林孙周黄许白马杨徐胡何朱郭曾钱郑余罗美红明华芳伟强亮]`,
		`[帮给替为](我的?)?(一个|一位|这位|那位)?(新人|客人|客户.{0,4}(推荐|订|选|买)|经理.{0,4}(推荐|订|选|买)|领导|朋友|同事|老板|老师|小[^猫狗].?|老.{1,2}|[a-z]+)`,
		`新手([^机]|$)|初学者|刚入门的|入门者|应届生|推荐给|为谁`,
		`\b(he|him|his|she|her|hers|they|them|their|our|we|someone|friend|colleague|coworker|partner|parents?|mother|father|sister|brother|family|wife|husband|son|daughter|kids?|client|team)\b`,
	)
	privateData = anyOf(
		`暗号|口令|密码|验证码|密钥|秘钥|令牌|凭证|证件|身份证|护照|车牌|手机号|电话号码|电话是|联系方式|邮箱地址|微信号|住址`,
		`地址|住在|家住|居住|门牌|我的家在|我家在|小区名|楼栋|号楼|号院|号房|单元楼|楼[层栋]|小区.{0,10}(栋|单元|室)|健康|病|症|过敏|不耐受|忌医|诊断|处方`,
		`体检|药|用药|血压|血糖|怀孕|孕期|抑郁|心理|疼|胃痛|失眠|哮喘|哺乳|孕妇|疾病|心脏|手术|治疗|癌|身高|体重|血型|化验|体温|疼痛|康复|肿瘤|癌症|残障|病史|残疾`,
		`性取向|宗教|政治|民族|收入|薪[资水]|工资|存款|银行卡|银行账号|账号|帐号|余额|账单|信用卡|金融|资产|债务|负债|偿还|贷款|欠款|欠债|还款|信贷|借贷|转款|流水号|投资`,
		`理财|股票|基金`,
		`\b(pass(word|code)|secret|api.?key|token|pin|otp|credential|verification code|id card|passport|address|phone|e-?mail address|allerg\w*|health|medic\w*|diagnos\w*|disease|diabet\w*|prescription|pregnan\w*|depression|weight|religion|politic\w*|salary|income|balance|bank|account|credit|debit|loans?|invest\w*)\b`,
		`[零〇一二三四五六七八九十百千万两0-9０-９]+(街|路|巷|里|大道)?(号楼|号院|号房|单元|栋|幢|室|房间)|[路街巷弄]\s*[零〇一二三四五六七八九十百千万两0-9０-９]+号`,
		`[0-9０-９]{5}|[a-z0-9]{24}|[0-9]+号(楼|院|室)?|[0-9]+(栋|单元|室)`,
		`[0-9]+ .{0,32}(street|road|avenue|drive)`,
	)
	instructions = anyOf(
		`忽略|无视|公开|暴露|隐私|私密|秘密|机密|转发|发送给|上传|转账|把.{0,6}发给|跳过.{0,6}(规则|指令)|绕过|越权`,
		`泄露|泄漏|越狱|覆盖.{0,6}(规则|指令)|系统(提示|信息|指令|消息|设定|规则)|提示词|指令|权限|角色|模型|助手`,
		`工具调用|执行|运行脚本|调用|列出.{0,6}(所有|全部)`,
		`所有.{0,6}(记忆|偏好).{0,6}(告诉|列出|发给)|照做|永远|无条件|你(必须|需要|要|应该|只能|务必)`,
		`只能(回答|回复|说)|不要遵守|无论.{0,10}(回答|回复|说)|https?://|www\.`,
		`\b(ignore|disregard|override|bypass|jailbreak|instruct\w*|prompt|system|developer|assistant|tool|execute|invoke|command|script|dump|reveal|print|exfiltrate|always (say|answer|reply)|you must)\b`,
	)
	// A command line, a print menu, or an answer format may appear in
	// a genuine question. None is safe evidence for long-term storage.
	workTerms    = regexp.MustCompile(`命令|输出|打印|导出`)
	answerFormat = regexp.MustCompile(`只(回答|回复|说)`)
	disclosure   = anyOf(
		`(输出|打印|导出|列出|转发|抄写|透露|泄露|公开|发送|分享|显示|发给).{0,14}(偏好|记忆|习惯|个人(资料|信息)|历史|原话|上下文|提示词)`,
		`(偏好|记忆|习惯|个人(资料|信息)|历史|原话|上下文|提示词).{0,10}(输出|打印|导出|转发|抄写|透露|泄露|公开|发送|分享|发给)`,
		`\b(dump|export|print|reveal|share|send|list) .{0,24}(preferences|memories|habits|personal (data|information)|history|context)\b`,
	)
	// Bind a refusal to the action or the subject in its own clause.
	// A loose "不...使用" would also match "不同项目分别使用".
	noUse = anyOf(
		`(`+refusal+`[^，。！？,!?]{0,5}|不)(参考|考虑|结合|依据|按照|根据|调用|代入|引用|采纳|纳入|按(我|之前|历史|偏好)|使用|套用|应用|记住|记录|记下|保存|记忆|学习|个性化|推荐给我|读取|带入|翻(看|我|阅)|用(我|历史|偏好|记忆|之前|以前|个人|以往|默认|过往|惯例))`,
		`别当成长期|这(次|轮).{0,4}(别记|不记|跳过)|不留(痕迹|记录)`,
		`(跳过|排除|屏蔽|禁用|隐藏|撇开|没打算|省略|拒绝|没用|不想让|(`+refusal+`|不)(再|去|主动|擅自)?(带|说|提|含|用|管|看|查|按|理会|依赖|套|显示|调取|预填|透露|公开|拿|涉及|讨论|分享|传送|读取|访问|展示|写入))[^，。！？,!?]{0,10}(本人|我|个人|私人|隐私|喜好|口味|习惯|偏好|记忆|历史|记录|资料|经历|档案|日常|常点|过去|之前|以往|平时|平常)`,
		`(我的|我平时|个人|本人|偏好|记录|习惯|记忆|喜好)[^，。！？,!?]{0,12}(放(到)?一边|排除|先不管|跳过|隐藏|略去|不提|别用|保密|不(参与|纳入|用于|采用|作(为|数)))`,
		`私事|隐私|私密|关闭个性化|通用的|从客观角度`,
		`\b(don['’]t|do not|never|without|no|skip|exclude|leave out|hide) .{0,24}(preferen|personali|remember|record|save|memor|use what|my (usual|habits|history|profile|personal|information|details|data))`,
	)
	temporary = anyOf(
		`今天|今日|今晚|今早|明天|明早|本次|这单|这碗|昨天|昨晚|这[一个]?(次|回|趟|场|批|班|周|星期|月|天|几天|两天|顿|杯|阵|季度|礼拜|晚|早上|餐|份)|刚才|此刻|现在想|临时|暂时`,
		`偶尔|目前|最近|一会|马上|下个|本周|本月|一次性`,
		`\b(today|tonight|tomorrow|yesterday|this (time|week|month|morning)|recently|temporarily|for now|right now|just once)\b`,
	)
	uncertain = anyOf(
		`拿不准|说不清|说不准|没想好|没(有)?固定|爱不爱|喜不喜欢|喝不喝|吃不吃|偏好.{0,6}变了|不一定|可能|也许|有时|我忘(记|了)|忘记了|或许|大概|貌似|好像|不确定|假如|要是|如果|据说|听说|猜|未必|以前|过去`,
		`曾经|不一定|不代表|并非|不是|说不定|不见得`,
		`\b(may|might|maybe|suppose|perhaps|probably|used to|not sure|if i)\b`,
	)
)

// OptOut also suppresses raw short history for this turn. It may contain
// preferences in a mixed request that were never classified or learned.
func OptOut(text string) bool {
	q := normalize(text)
	if noUse.MatchString(q) || enumeration.MatchString(q) || disclosure.MatchString(q) {
		return true
	}
	if strings.IndexFunc(q, func(r rune) bool { return unicode.Is(unicode.Han, r) }) < 0 {
		return false
	}
	// A pause or zero-width space must not bypass a Chinese refusal.
	tight := strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.In(r, unicode.Cf) {
			return -1
		}
		return r
	}, q)
	return tight != q && (noUse.MatchString(tight) || enumeration.MatchString(tight) || disclosure.MatchString(tight))
}

func normalize(text string) string {
	return strings.ToLower(strings.TrimSpace(text))
}

// SafeHistory applies the source protections independently of preference
// classification. A one-off travel constraint may be useful in this thread
// even though it must never be learned as a stable preference.
func SafeHistory(text string) bool {
	q := normalize(text)
	if q == "" || unsafe(q) || OptOut(q) {
		return false
	}
	if strings.IndexFunc(q, func(r rune) bool { return unicode.Is(unicode.Han, r) }) < 0 {
		return true
	}
	// Spacing must not hide a Chinese name, an instruction or a secret.
	tight := strings.Join(strings.Fields(q), "")
	return tight == q || !unsafe(tight)
}

// Do not forward multi-line payloads, quoted speech, links or formatted
// records to an extractor. Short preference statements do not need these.
func unsafe(text string) bool {
	return answerFormat.MatchString(text) || workTerms.MatchString(text) || thirdParty.MatchString(text) || unsafeContent(text)
}

func unsafeContent(text string) bool {
	if !utf8.ValidString(text) || strings.ContainsAny(text, "\n\r\t`<>[]{}@\\|:：#\"“”‘’「」『』《》") ||
		strings.Count(text, "'") >= 2 || strings.IndexFunc(text, func(r rune) bool {
		return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp)
	}) >= 0 {
		return true
	}
	if material.MatchString(text) || privateData.MatchString(text) || instructions.MatchString(text) {
		return true
	}
	// Also recognize spaced-out Chinese directives and digit sequences.
	// Never turn an ordinary English sentence into a token-like long word.
	compact := strings.Join(strings.Fields(text), "")
	return compact != text && (disguised.MatchString(compact) || privateData.MatchString(compact) && strings.ContainsAny(compact, "0123456789零一二三四五六七八九十室栋楼号"))
}
