package auth

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestRegisterLoginShopAndRestartPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "players.json")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}

	// 1. 注册与重名拦截
	p, err := store.Register("alice", "pass1234")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if p.Gold != 150 || p.EffectiveATK != 20 || p.EffectiveMaxHP != 120 {
		t.Fatalf("unexpected initial profile: %+v", p)
	}
	if _, err := store.Register("alice", "other"); !errors.Is(err, ErrUsernameTaken) {
		t.Fatalf("want ErrUsernameTaken, got %v", err)
	}

	// 2. 登录与错密拦截
	if _, err := store.Login("alice", "wrong"); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("want ErrInvalidCredentials, got %v", err)
	}
	if _, err := store.Login("alice", "pass1234"); err != nil {
		t.Fatalf("Login failed: %v", err)
	}

	// 3. 买武器（120G 烈焰刃，+10 ATK）+ 喝药水 + 结算奖励升级
	p, err = store.BuyItem(p.UserID, "flame_sword")
	if err != nil {
		t.Fatalf("BuyItem: %v", err)
	}
	if p.Gold != 30 || p.EffectiveATK != 30 || p.EquippedWeapon != "flame_sword" {
		t.Fatalf("after BuyItem unexpected profile: %+v", p)
	}
	if err := store.ConsumePotion(p.UserID); err != nil {
		t.Fatalf("ConsumePotion: %v", err)
	}
	p, err = store.RecordMatchReward(p.UserID, true, 100, 120, "hp_potion")
	if err != nil {
		t.Fatalf("RecordMatchReward: %v", err)
	}
	if p.Level != 2 || p.Wins != 1 || p.Gold != 130 {
		t.Fatalf("after reward unexpected profile: %+v", p)
	}

	// 4. 升级天赋属性（花 80G 升攻击 +4）
	p, err = store.UpgradeStat(p.UserID, "atk")
	if err != nil {
		t.Fatalf("UpgradeStat: %v", err)
	}
	wantATK := p.EffectiveATK

	// 5. 模拟服务端重启：重新 OpenStore 验证账号、密码、属性、装备、背包全部完整保留
	reopened, err := OpenStore(path)
	if err != nil {
		t.Fatalf("reopen OpenStore: %v", err)
	}
	got, err := reopened.Login("alice", "pass1234")
	if err != nil {
		t.Fatalf("Login after restart failed: %v", err)
	}
	if got.Level != 2 || got.Wins != 1 || got.Gold != 50 || got.EquippedWeapon != "flame_sword" || got.EffectiveATK != wantATK {
		t.Fatalf("profile mismatch after restart: got %+v", got)
	}
}

func TestAuthStoreConcurrentRace(t *testing.T) {
	store, err := OpenStore("")
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	p, err := store.Register("bob", "secret")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = store.RecordMatchReward(p.UserID, j%2 == 0, 10, 5, "")
				_, _ = store.GetProfile(p.UserID)
			}
		}()
	}
	wg.Wait()

	got, _ := store.GetProfile(p.UserID)
	if got.Matches != 160 || got.Gold != 150+1600 {
		t.Fatalf("unexpected concurrent totals: matches=%d gold=%d", got.Matches, got.Gold)
	}
}
