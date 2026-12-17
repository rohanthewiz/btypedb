package btypedb

// Read views of a transaction.
//
// A read view is a read-only transaction over the state of another
// transaction as it stands at the call: its own uncommitted writes
// included, anything it writes afterward excluded. It is a frozen
// snapshot taken from inside a transaction, where Begin(false) can only
// snapshot the committed head.
//
// The layer above needs one to give a statement Postgres's snapshot
// semantics inside a transaction. A statement's subqueries must not see
// the rows the statement itself writes (an upsert's DO UPDATE or
// RETURNING subquery, in bytdb), and a cursor paged across several
// fetches must not see the transaction's later statements. Both read
// "the transaction, as of a moment", which neither the head (missing the
// transaction's earlier writes) nor the live transaction (gaining its
// later ones) gives.
//
// Cost and lifetime. A writable transaction's view is an O(1)
// copy-on-write copy of its state, the same copy Savepoint takes: every
// tree's root is shared until one side writes, and the writer then
// copies only the nodes on its path. A read-only transaction's state
// never changes, so its view shares the same snapshot and takes one more
// reference on it. The view is wrapped as a shared read snapshot with
// a single holder, so it goes through the read-only paths Commit,
// Rollback and Savepoint already have, and its trees are released when
// it finishes.
//
//	 writable tx ──ReadView──► copy of tx.state ──► view (read-only Tx)
//	     │ (writes after the call)      refs = 1        │
//	     ▼                                              ▼
//	 tx.state diverges by COW      Rollback/Commit: refs 0 → release
//
// The view does not depend on its parent after the call. The parent may
// keep writing, roll back to a savepoint, commit or roll back, and the
// view still reads the state it was given. That is what lets a portal
// outlive the statement that opened it. Every view must still be
// finished with Rollback (or Commit) to release its copy, as any
// transaction must.
//
// Reads through a view are the parent's reads. A view's results feed
// the parent's writes (an upsert's DO UPDATE value, a cursor's rows the
// client acts on), so under serializable validation the parent's
// Commit must vouch for them. A view of a writable transaction
// therefore records MarkRead and MarkReadRange on the parent, while
// the parent is open, and reports the parent's TracksReads. Validating
// them against the parent's base is exact: the view holds the parent's
// base plus the parent's own writes, and only commits since that base
// can have changed what it read. Once the parent has finished, the
// marks go nowhere, as they would on the parent itself.
//
// Concurrency: a view's reads (Get, the iterators) touch only its own
// copy and may run on any goroutine. MarkRead, MarkReadRange and
// TracksReads on a view of a writable transaction touch the parent, so
// they fall under the parent's rule: not concurrently with its use.

// ReadView returns a read-only transaction over this transaction's
// current state, uncommitted writes included. Later writes through tx
// do not show in the view, and the view stays valid after tx finishes.
// Finish it with Rollback.
func (tx *Tx[K, V]) ReadView() (*Tx[K, V], error) {
	if tx.done {
		return nil, ErrTxClosed
	}
	if tx.shared != nil {
		// Read-only: the state is frozen already, so share it. tx holds
		// a reference until it finishes, so the snapshot cannot be
		// dead, and acquire cannot fail. The check stays for safety,
		// as in beginRead.
		if !tx.shared.acquire() {
			return nil, ErrTxClosed
		}
		// A view of a view reads for the same parent (nil for a view
		// of a plain read-only transaction, which records nothing).
		return &Tx[K, V]{db: tx.db, state: tx.state, shared: tx.shared, readsTo: tx.readsTo}, nil
	}
	// Writable: copy under mu, which every Copy and Release of trees
	// that share nodes needs (see Savepoint).
	tx.db.mu.Lock()
	st := tx.state.copy()
	tx.db.mu.Unlock()
	s := &sharedRead[K, V]{state: st}
	s.refs.Store(1) // the view itself; it is never cached
	return &Tx[K, V]{db: tx.db, state: st, shared: s, readsTo: tx}, nil
}
