package proxy

// fifoMap evicts keys in insertion order. Callers own synchronization.
type fifoMap[K comparable, V any] struct {
	values   map[K]V
	order    []K
	next     int
	capacity int
}

func (m *fifoMap[K, V]) set(key K, value V) {
	if m.values == nil {
		if m.capacity <= 0 {
			m.capacity = 4096
		}
		m.values = make(map[K]V)
	}
	if _, exists := m.values[key]; !exists {
		if len(m.order) < m.capacity {
			m.order = append(m.order, key)
		} else {
			delete(m.values, m.order[m.next])
			m.order[m.next] = key
			m.next = (m.next + 1) % m.capacity
		}
	}
	m.values[key] = value
}
