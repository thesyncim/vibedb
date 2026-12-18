package raftauthority

// MessageSlot owns a detached control frame. After the last synchronous
// consumer has copied the data, the owner may release it exactly once.
// A bounded idle list is shared across groups, including during renewals.
type MessageSlot struct {
	Message Message
	Release func()
}

var idleMessages = make(chan *MessageSlot, 32)

func TakeMessage(value Message) *MessageSlot {
	var slot *MessageSlot
	select {
	case slot = <-idleMessages:
	default:
		slot = new(MessageSlot)
		slot.Release = slot.put
	}
	slot.Message = value
	return slot
}

func (s *MessageSlot) put() {
	s.Message = Message{}
	select {
	case idleMessages <- s:
	default:
	}
}
