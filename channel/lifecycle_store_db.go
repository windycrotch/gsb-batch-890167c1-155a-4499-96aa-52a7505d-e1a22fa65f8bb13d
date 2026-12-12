package channel

import (
	"time"

	"github.com/Hucaru/Valhalla/common"
)

// dbLifecycleStore is the production LifecycleStore backed by MySQL via
// common.DB. All statements are idempotent and the terminal cleanup is a
// guarded compare-and-swap so a stale settlement from an old channel can
// never reset the presence owned by a destination channel.
type dbLifecycleStore struct {
	owner   OwnerScope
	ownerID int32
	// notifyOffline publishes the world-server disconnect packet. It is wired
	// to the channel/cash-shop world connection by the owning server.
	notifyOffline func(charID int32, name string, guildID int32)
}

// NewDBLifecycleStore builds the MySQL-backed store for a channel
// (OwnerChannel, ownerID = server.id) or the cash shop (OwnerCashShop).
func NewDBLifecycleStore(owner OwnerScope, ownerID int32, notifyOffline func(charID int32, name string, guildID int32)) LifecycleStore {
	return &dbLifecycleStore{owner: owner, ownerID: ownerID, notifyOffline: notifyOffline}
}

func (s *dbLifecycleStore) LoadPresence(charID int32) (Presence, error) {
	var p Presence
	var channelID, migrationID int32
	var inCashShop int
	if err := common.DB.QueryRow(
		"SELECT channelID, migrationID, inCashShop FROM characters WHERE ID=?",
		charID,
	).Scan(&channelID, &migrationID, &inCashShop); err != nil {
		return p, err
	}
	p.ChannelID = channelID
	p.MigrationID = migrationID
	p.InCashShop = inCashShop != 0

	now := time.Now().UnixMilli()
	var active int
	var destinationID int32
	if err := common.DB.QueryRow(
		`SELECT COUNT(*), COALESCE(MAX(destinationID), 0)
		 FROM pending_migrations
		 WHERE characterID=? AND consumedAt=0 AND expiresAt>=?`,
		charID, now,
	).Scan(&active, &destinationID); err != nil {
		return p, err
	}
	p.ActivePending = active > 0
	p.PendingDestination = destinationID
	return p, nil
}

func (s *dbLifecycleStore) ClearPresence(req ClearRequest) (bool, error) {
	// The departure owns this character's migration footprint: drop any
	// pending handoff row for the character before the guarded reset. The
	// reset itself is the linearization point and is conditional on ownership.
	if _, err := common.DB.Exec("DELETE FROM pending_migrations WHERE characterID=?", req.CharID); err != nil {
		return false, err
	}

	var query string
	var args []any
	switch req.Owner {
	case OwnerCashShop:
		query = `UPDATE characters
			SET channelID=-1, migrationID=-1, inCashShop=0
			WHERE ID=? AND inCashShop=1`
		args = []any{req.CharID}
	case OwnerChannel:
		if req.AbortMigration {
			// A migration armed by this channel whose handoff packet was never
			// delivered: the row still carries this channel's channelID and an
			// armed migrationID (target channel or cash shop id 50).
			query = `UPDATE characters
				SET channelID=-1, migrationID=-1, inCashShop=0
				WHERE ID=? AND channelID=? AND migrationID<>-1`
			args = []any{req.CharID, req.OwnerID}
		} else {
			// Ordinary disconnect: only clear while this channel still owns
			// the clean online row. If the character was claimed elsewhere the
			// UPDATE matches zero rows and the caller skips unlock/notify.
			query = `UPDATE characters
				SET channelID=-1, migrationID=-1, inCashShop=0
				WHERE ID=? AND channelID=? AND migrationID=-1`
			args = []any{req.CharID, req.OwnerID}
		}
	default:
		query = `UPDATE characters SET channelID=-1, migrationID=-1, inCashShop=0 WHERE ID=?`
		args = []any{req.CharID}
	}

	res, err := common.DB.Exec(query, args...)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

func (s *dbLifecycleStore) ReconcileAccount(accountID int32) error {
	_, err := common.ReconcileAccountLoginState(accountID)
	return err
}

func (s *dbLifecycleStore) NotifyOffline(charID int32, name string, guildID int32) {
	if s.notifyOffline != nil {
		s.notifyOffline(charID, name, guildID)
	}
}
