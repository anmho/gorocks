package compaction

import "sync"

// Manager is a placeholder for background flush + compaction scheduling. It
// currently runs tasks synchronously while tracking outstanding jobs for clean
// shutdowns.
type Manager struct {
	wg sync.WaitGroup
}

// New returns a manager ready to execute background work.
func New() *Manager {
	return &Manager{}
}

// Schedule executes job in a new goroutine and waits for completion on Close.
func (m *Manager) Schedule(job func()) {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		job()
	}()
}

// Close waits for scheduled jobs to finish.
func (m *Manager) Close() error {
	m.wg.Wait()
	return nil
}
