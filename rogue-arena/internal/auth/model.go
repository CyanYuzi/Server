package auth

// 物品类型常量
const (
	ItemKindWeapon     = "weapon"
	ItemKindArmor      = "armor"
	ItemKindConsumable = "consumable"
)

// ItemDef 局外商店与掉落物品目录定义。
type ItemDef struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
	Price    int    `json:"price"`
	ATKBonus int    `json:"atk_bonus"`
	HPBonus  int    `json:"hp_bonus"`
	Desc     string `json:"desc"`
}

// ShopCatalog 游戏内置商店与装备目录（服务端权威配置）。
var ShopCatalog = []ItemDef{
	{ID: "iron_blade", Name: "铁剑", Kind: ItemKindWeapon, Price: 0, ATKBonus: 0, Desc: "初始武器，均衡可靠"},
	{ID: "flame_sword", Name: "烈焰刃", Kind: ItemKindWeapon, Price: 120, ATKBonus: 10, Desc: "攻击力 +10"},
	{ID: "frost_spear", Name: "寒冰长枪", Kind: ItemKindWeapon, Price: 240, ATKBonus: 18, Desc: "攻击力 +18"},
	{ID: "leather_vest", Name: "轻皮甲", Kind: ItemKindArmor, Price: 100, HPBonus: 35, Desc: "最大生命 +35"},
	{ID: "dragon_plate", Name: "龙鳞甲", Kind: ItemKindArmor, Price: 220, HPBonus: 75, Desc: "最大生命 +75"},
	{ID: "hp_potion", Name: "生命药水", Kind: ItemKindConsumable, Price: 30, HPBonus: 45, Desc: "局内使用立即回复 45 HP"},
}

var catalogMap = func() map[string]ItemDef {
	m := make(map[string]ItemDef, len(ShopCatalog))
	for _, item := range ShopCatalog {
		m[item.ID] = item
	}
	return m
}()

func LookupItem(id string) (ItemDef, bool) {
	def, ok := catalogMap[id]
	return def, ok
}

// ItemStack 玩家背包里的单个物品堆叠记录。
type ItemStack struct {
	ItemID   string `json:"item_id"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
	Count    int    `json:"count"`
	ATKBonus int    `json:"atk_bonus"`
	HPBonus  int    `json:"hp_bonus"`
}

// PlayerProfile 对外展示的玩家角色档案（不含密码哈希与盐值）。
type PlayerProfile struct {
	UserID         uint64      `json:"user_id"`
	Username       string      `json:"username"`
	Level          int         `json:"level"`
	XP             int         `json:"xp"`
	Gold           int         `json:"gold"`
	Wins           int         `json:"wins"`
	Matches        int         `json:"matches"`
	BaseMaxHP      int         `json:"base_max_hp"`
	BaseATK        int         `json:"base_atk"`
	BaseSpeed      float32     `json:"base_speed"`
	EquippedWeapon string      `json:"equipped_weapon"`
	EquippedArmor  string      `json:"equipped_armor"`
	EffectiveMaxHP int         `json:"effective_max_hp"`
	EffectiveATK   int         `json:"effective_atk"`
	EffectiveSpeed float32     `json:"effective_speed"`
	Inventory      []ItemStack `json:"inventory"`
}

// PlayerRecord 持久化落盘记录（含随机盐与 SHA-256 密码哈希）。
type PlayerRecord struct {
	UserID         uint64         `json:"user_id"`
	Username       string         `json:"username"`
	Salt           string         `json:"salt"`
	PasswordHash   string         `json:"password_hash"`
	Level          int            `json:"level"`
	XP             int            `json:"xp"`
	Gold           int            `json:"gold"`
	Wins           int            `json:"wins"`
	Matches        int            `json:"matches"`
	BaseMaxHP      int            `json:"base_max_hp"`
	BaseATK        int            `json:"base_atk"`
	BaseSpeed      float32        `json:"base_speed"`
	EquippedWeapon string         `json:"equipped_weapon"`
	EquippedArmor  string         `json:"equipped_armor"`
	Inventory      map[string]int `json:"inventory"`
}

func (r *PlayerRecord) ToProfile() *PlayerProfile {
	effHP := r.BaseMaxHP
	effATK := r.BaseATK
	if w, ok := LookupItem(r.EquippedWeapon); ok {
		effATK += w.ATKBonus
	}
	if a, ok := LookupItem(r.EquippedArmor); ok {
		effHP += a.HPBonus
	}

	inv := make([]ItemStack, 0, len(r.Inventory))
	for _, def := range ShopCatalog {
		if cnt := r.Inventory[def.ID]; cnt > 0 {
			inv = append(inv, ItemStack{
				ItemID:   def.ID,
				Name:     def.Name,
				Kind:     def.Kind,
				Count:    cnt,
				ATKBonus: def.ATKBonus,
				HPBonus:  def.HPBonus,
			})
		}
	}

	return &PlayerProfile{
		UserID:         r.UserID,
		Username:       r.Username,
		Level:          r.Level,
		XP:             r.XP,
		Gold:           r.Gold,
		Wins:           r.Wins,
		Matches:        r.Matches,
		BaseMaxHP:      r.BaseMaxHP,
		BaseATK:        r.BaseATK,
		BaseSpeed:      r.BaseSpeed,
		EquippedWeapon: r.EquippedWeapon,
		EquippedArmor:  r.EquippedArmor,
		EffectiveMaxHP: effHP,
		EffectiveATK:   effATK,
		EffectiveSpeed: r.BaseSpeed,
		Inventory:      inv,
	}
}
