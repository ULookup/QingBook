package personal

import (
	"regexp"
	"slices"
	"strings"
)

// A shared vocabulary bounds what an extractor can write and what a query
// can use. Matching a field never suffices to authorize personalization.
type field struct {
	key   string
	match *regexp.Regexp
}

func slot(key, pattern string) field { return field{key, regexp.MustCompile(pattern)} }

var ingredientMention = func() *regexp.Regexp {
	var names []string
	for _, item := range ingredients {
		names = append(names, item.aliases)
	}
	return anyOf(names...)
}()

var fields = []field{
	slot("food", "饮食|口味|忌口|菜单|点单|烧烤|小吃|辣度|辣子|麻辣|调味|咸淡|[份道个]菜|吃|餐|饭|点菜|外卖|火锅|配料|菜品|食物|食材|素菜|饺子|美食|[蒸炖炸煮凉热炒]菜|做菜|配菜|菜谱|香菜|辣椒|素食|牛肉|面馆|蔬菜|主菜|烹饪|菜系|酸奶|早餐|午膳|面包|肉类|\\b(food|meal|eat|eating|dinner|lunch|breakfast|diet|restaurant|spicy|cilantro|coriander)\\b"),
	slot("food.noodles", "面条|[碗份凉炒拌]面|面(煮|食|馆)|汤面|拌面|吃面|拉面|面馆|意面|粉面|肉面|noodles?"),
	slot("food.cooking", "做饭|做菜|备菜|配菜|油量|下厨|快手菜|家常菜|快手餐|烹饪|烹调|烹制|[煎蒸炒炖].{0,5}[煎蒸炒炖]|烘焙|食谱|菜谱|烤面包|cook(ing)?|recipes?"),
	slot("food.style", "清蒸|清炖|油量|菜系|清淡|少油|少盐|蒸菜|烤制|烘焙|炖菜|凉拌|素食|vegetarian|vegan"),
	slot("food.dairy", "酸奶|奶酪|乳制品|yogu?rt|cheese|dairy"),
	slot("food.preference", "爱吃|喜欢吃|常吃|口味|favorite food|like to eat"),
	slot("food.order", "点餐|外卖|点菜|takeout|takeaway"),
	slot("drink", "饮料|饮品|喝|奶茶|果汁|饮水|口味|drinks?|beverages?"),
	{"drink.coffee", coffee},
	slot("drink.coffee.brew", "手冲|冲咖啡|冲泡咖啡|咖啡机|咖啡壶|咖啡豆|coffee maker|brew|pour.over"),
	slot("drink.caffeine", "咖啡因|caffeine"),
	slot("drink.milktea", "奶茶|珍奶|珍珠|波霸|milk tea|boba"),
	slot("drink.tea", "茶叶|喝茶|茶的品种|[^奶]茶饮|[^奶]茶($|[，。？！、])|热茶|凉茶|冰茶|么茶|种茶|杯茶|壶茶|泡茶|绿茶|红茶|花茶|乌龙|\\btea\\b"),
	slot("drink.water", "饮用水|水温|温度的水|喝水|白水|[冷热冰温]的?水|water"),
	slot("travel", "旅行|出行|旅游|文旅|参观|观光|近郊|出游|短途游|去处|景点|出差|游玩|游览|出去玩|[一二两三]日游|周边游|行程([^序]|$)|自由行|旅行团|景区|老城|陌生.{0,3}城|trip|travel|vacation"),
	slot("travel.hotel", "酒店|宾馆|住宿|订房|民宿|旅店|旅馆|客房|住哪|挑房|房型|选房|住处|hotel|lodging"),
	slot("travel.seat", "座位|座席|坐在哪|坐在那|换座|座次|空位|车厢|坐.{0,6}位置|位置坐|靠窗|窗边|过道|选座|坐哪|哪儿坐|哪边坐|seat|aisle|window"),
	slot("travel.transport", "跨城|跨省|铁路|航空|订票|长途|高铁|动车|火车|早班车|坐车|飞机|航班|机票|买票|车票|自驾|交通|坐船|train|flight|plane"),
	slot("travel.commute", "通勤|代步|上下班|上班|下班|去(公司|单位|办公室)|市内|城里|骑行|骑车|地铁|commut|subway|bik(e|ing)"),
	slot("travel.luggage", "行李|拉杆箱|登机箱|背包|双肩包|包裹|带.{0,5}包|luggage|backpack"),
	slot("schedule", "日程|安排|有事|每?周[一二三四五六日天]|星期[一二三四五六日天]|有空|时段|几点|什么时候|作息|固定|每周|每天|计划表|schedule|routine"),
	slot("schedule.meeting", "开会|参会|会议|开个会|复盘会|沟通会|远程(答疑|会议|通话)|碰头|碰个头|场会|短会|约会|讨论|例会|周会|汇报会|项目会|启动会|meeting|conference"),
	slot("schedule.reminder", "提醒|提示|闹钟|闹铃|会前通知|提前.{0,8}(叫|通知)|前.{0,5}分钟通知|提前量|提醒事项|remind|alert"),
	slot("schedule.focus", "重要|重点|任务|专注|专心|集中注意力|最难|难题|用脑|难活|费脑|要紧|待办|优先级|priorit|tasks?"),
	slot("schedule.sleep", "作息|就寝|睡|上床|起床|早起|午休|午觉|午间|休息|打盹|爬起来|几点起|时候起|眯一会|bedtime|sleep|wake up|nap"),
	slot("sport", "运动|锻炼|健身|体能训练|sport|exercise|workout"),
	slot("sport.run", "跑步|路跑|配速|跑法|跑得|跑量|想跑|跑速|跑伴|跑道|跑到|跑团|跑一回|跑.{0,4}公里|去跑|跑多远|跑一圈|跑几|慢跑|长跑|短跑|跑一趟|约跑|跑友|冲刺|马拉松|\\brun(ning)?\\b|jogg"),
	slot("sport.swim", "泳|水上运动|swim"),
	slot("sport.ball", "羽毛球|篮球|足球|网球|乒乓|排球|球场|球课|球拍|badminton|tennis|basketball|football"),
	slot("sport.outdoor", "散个?步|走路|遛弯|溜达|徒步|爬山|登山|露营|帐篷|野餐|户外|饭后.{0,4}走|camping|hik(e|ing)|walk"),
	slot("tech", "编程|程序|代码|开发|技术栈|后端|前端|框架|软件|coding|programming|developer"),
	slot("tech.language", "编程语言|程序语言|后端语言|后端示例|语言写|程序用什么写|语言.{0,8}做|(熟|熟悉|惯用|拿手|顺手)的语言|用什么语言|写.*语言|python|golang|javascript|rust|programming language"),
	slot("tech.editor", "编辑器|写代码|写程序|vs code|vscode|vim|\\bide\\b|editor"),
	slot("tech.platform", "linux|windows|macos|操作系统|电脑系统|开发.{0,6}系统|工作(机|电脑)|系统平台|系统.{0,4}编辑器|种系统|工作平台|平台上|安卓|ios"),
	slot("tech.database", "数据库|存储|数据存|存数据|业务数据|选.{0,3}库|postgres|mysql|sqlite|database"),
	slot("tech.tools", "调试|代码提交|合并请求|交代码|提交(代码|修改|所有|记录|风格)|本地.{0,4}服务|命令行|docker|curl|linux|git|开发环境|终端|debug"),
	slot("tech.tests", "单元测试|单测|测试用例|设计测试|[写补]测试|测试(顺序|案例)|[批组]测试|测试.{0,4}覆盖|unit test"),
	slot("work", "工作习惯|办公|协作|工作方式|workflow"),
	slot("work.email", "邮[件箱]|电邮|来信|回信|e-?mail"),
	slot("work.report", "报告|汇报|周报|月报|总结|report"),
	slot("work.format", "版式|对比|比较(方案|结果|方法|方式|一下|数据|优劣|不同)|对照|差异|表格|列表|图表|利弊|排版|compare|comparison|table"),
	slot("work.writing", "讲解方法|答复|行文|表达方式|措辞|语气|文字风格|文风|写作|产品需求|用户故事|回复|回答|回复风格|口吻|writing|tone|responses?|answers?|replies"),
	slot("study", "学习|初学|学.{0,4}新|新知识|接触新|读书计划|学会|自学|初次了解|第一次了解|初次接触|第一次接触|入门方式|教学|复习|learn|stud(y|ies)"),
	slot("study.language", "外语|[英法德日韩西]语|第二语言|单词|背词|生词|词汇|听力|口音|发音|英音|美音|english|japanese|vocabulary"),
	slot("hobby", "爱好|兴趣|娱乐|消遣|hobb(y|ies)"),
	slot("hobby.movies", "电影|选片|影展|影迷|(^|[^投])影片|部片|恐怖片|悬疑片|科幻片|片子|影视|看剧|电视剧|动画片|纪录片|喜剧|片尾|movie|film"),
	slot("hobby.music", "音乐|歌|乐队|唱片|曲风|民谣|舞曲|小提琴|摇滚|爵士乐|古典乐|吉他|钢琴|乐器|music|songs?|guitar|piano"),
	slot("hobby.photo", "摄影|照片|拍照|拍街景|拍风景|取景|街拍|摄影机|相机|拍摄|相册|镜头|photo|camera"),
	slot("hobby.games", "游戏|桌游|棋类|下棋|game"),
	slot("hobby.reading", "看书|看.{0,3}书|爱读|阅读|读物|传记|书店|书籍|纸质书|电子书|小说|读.{0,8}书|books?|reading"),
	slot("hobby.crafts", "手帐|手工|贺卡|画画|话剧|手作|crafts?"),
	slot("shopping", "买东西|购物|实体店|网购|数码产品|shopping"),
	slot("shopping.clothes", "衣服|风衣|夹克|衣料|[长短]袖|背心|衬[衣衫]|面料|上衣|套头衫|衣物|裤子|外套|穿搭|服装|穿衣|clothes|shirt|jacket"),
	slot("shopping.shoes", "鞋|靴|shoes|sneakers"),
	slot("shopping.color", "颜色|配色|色系|[红蓝白绿黑黄紫粉橙米灰棕褐]色|colou?r"),
	slot("home", "家居|家具|装修|卧室|客厅|室内设计|furniture"),
	slot("home.light", "灯|照明|冷光|暖光|light(ing)?|lamp"),
	slot("home.garden", "阳台|花盆|窗台|植物|花草|养花|园艺|种植|garden|plant"),
	slot("pet", "宠物|品种|养.{0,4}动物|小动物|猫|狗|养鱼|pet|\\b(cat|dog)s?\\b"),
	slot("pet.toy", "玩具|逗猫|toy"),
	slot("files.notes", "笔记|记事本|记录想法|记.{0,4}想法|markdown|notes?"),
	slot("files.archive", "备份|归档|文件夹|文档|存档|打包文件|压缩格式|压缩包|文件格式|pdf|archive|backup"),
}

// Independent attributes of the same subject must coexist. A field only
// applies when its parent was also recognized in the statement.
var attributes = []field{
	slot("shopping.clothes.color", "颜色|配色|色系|[红蓝白绿黑黄紫粉橙米灰棕褐]色|colou?r"),
	slot("shopping.clothes.fabric", "面料|材质|衣料|用料|料子|棉|亚麻|丝绸|羊毛|fabric|cotton|wool"),
	slot("food.cooking.duration", "分钟|小时|时长|时间|快手|minutes?|hours?"),
	slot("food.cooking.baking", "烘焙|烤|bake"),
	slot("travel.hotel.location", "距离|离.{0,8}(站|机场|市区|景点|中心|海边)|附近|交通|地铁|步行|走路|走多远|地段|位置|城区|near|walk"),
	slot("travel.commute.weather", "什么天气|恶劣天气|雨|雪|大风|雾霾|rain|snow"),
	slot("travel.transport.time", "早|晚|夜|班次|出发时间|early|late"),
	slot("travel.transport.route", "自驾|坐船|路线|山路|drive|route"),
	slot("travel.sightseeing", "去处|景点|探访|参观|观光|逛|名胜|博物馆|公园|sightseeing|museum"),
	slot("travel.itinerary", "每天|每日|一天|日均|安排|规划|行程|节奏|几个景点|[一二三四五]日(游|路线)|itinerary"),
	slot("tech.tools.debug", "调试|debug"),
	slot("tech.tools.version", "版本管理|提交|git|svn"),
	slot("schedule.meeting.duration", "多久|分钟|小时|时长|长度|超过|控制在|多长|最长|结束时间|minutes?|hours?|duration"),
	slot("schedule.meeting.time", "避开|上午|下午|晚上|哪天|周|星期|时间|时段|何时|when|morning|afternoon"),
	slot("schedule.meeting.agenda", "议程|开场|开头|第一件事|顺序|一开始|agenda"),
	slot("schedule.meeting.format", "线上|线下|远程|摄像头|视频|语音|电话|online|video|audio"),
	slot("schedule.sleep.nap", "午休|午睡|午觉|午间|中午|打盹|午后.{0,5}休息|nap"),
	slot("schedule.sleep.wake", "起床|早起|起身|起来|正常起|几点起|时候起|wake"),
	slot("sport.run.distance", "公里|千米|距离|路程|跑量|多远|里程|distance|miles?|km"),
	slot("sport.run.pace", "速度|配速|强度|节奏|公里.{0,6}分[钟秒]|慢跑|冲刺|pace|speed"),
	slot("sport.ball.venue", "露天|室内|室外|球场|venue|indoor|outdoor"),
	slot("sport.outdoor.camping", "露营|帐篷|camping|tent"),
	slot("sport.outdoor.hiking", "徒步|登山|爬山|hik(e|ing)"),
	slot("sport.outdoor.walk", "散步|步行|走路|遛弯|溜达|walk"),
	slot("study.language.level", "初级|中级|高级|入门|阶段|程度|难度|水平|级别|level"),
	slot("study.language.words", "单词|背词|生词|词汇|vocabulary"),
	slot("study.language.accent", "发音|读法|读音|口音|英音|美音|听力|accent"),
	slot("hobby.movies.avoid", "不看|不(喜欢|爱)看|拒绝|讨厌|avoid|never"),
	slot("hobby.photo.style", "风格|色调|逆光|顺光|光线|调色|黑白|彩色|街头|街拍|构图|色彩|肖像|人像|portrait|style"),
	slot("work.report.schedule", "每周|每月|星期|周[一二三四五六日天]|定期|weekly|monthly"),
	slot("hobby.photo.camera", "相机|器材|设备|机器|镜头|品牌|camera|lens"),
	slot("hobby.photo.organization", "整理|分类|归类|分组|归档|文件夹|organize|folder"),
}

func prefix(key, parent string) bool {
	return key == parent || strings.HasPrefix(key, parent+".")
}

func topic(key string) string {
	first, _, _ := strings.Cut(key, ".")
	return first
}

func distinct(keys []string, key string) []string {
	if !slices.Contains(keys, key) {
		return append(keys, key)
	}
	return keys
}

var englishAccent = regexp.MustCompile(`美式(英[语文]|发音|读音|读法|口音|拼写)`)

func fieldsIn(text string) []string {
	// Avoid treating pronunciation as coffee, or "taste in films"
	// as a request for dietary restrictions.
	text = englishAccent.ReplaceAllString(text, "$1")
	if strings.Contains(text, "口味") && !strings.Contains(text, "饮食") {
		for _, f := range fields {
			if prefix(f.key, "hobby") && f.match.MatchString(text) {
				text = strings.ReplaceAll(text, "口味", "偏好")
				break
			}
		}
	}
	var keys []string
	for _, f := range fields {
		if f.match.MatchString(text) {
			keys = append(keys, f.key)
		}
	}
	if !slices.Contains(keys, "food") && ingredientMention.MatchString(text) {
		keys = append(keys, "food")
	}
	if slices.Contains(keys, "food") && strings.Contains(text, "做法") {
		keys = distinct(keys, "food.style")
	}
	for _, f := range attributes {
		parent := f.key[:strings.LastIndexByte(f.key, '.')]
		if slices.Contains(keys, parent) && f.match.MatchString(text) {
			keys = append(keys, f.key)
		}
	}
	return keys
}

// Prefer the most specific recognized field for a single complete claim.
func preferred(keys []string) string {
	best := ""
	for _, k := range keys {
		if best == "" || best == "food.cooking" && k == "food.style" || strings.Count(k, ".") > strings.Count(best, ".") || best == "schedule" || best == "drink" {
			best = k
		}
	}
	return best
}

func topicsOf(keys []string) []string {
	var topics []string
	for _, key := range keys {
		topics = distinct(topics, topic(key))
	}
	return topics
}

// Do not let the generic word "drink" broaden a specific tea request.
func specific(keys []string) []string {
	return slices.DeleteFunc(slices.Clone(keys), func(key string) bool {
		return slices.ContainsFunc(keys, func(other string) bool { return key != other && prefix(other, key) })
	})
}
