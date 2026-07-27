package streamlet

import "time"

type Kind uint8

const (
	KindData Kind = iota
	KindWatermark
	KindBarrier
)

func (k Kind) String() string {
	switch k {
	case KindData:
		return "data"
	case KindWatermark:
		return "watermark"
	case KindBarrier:
		return "barrier"
	default:
		return "unknown"
	}
}

type Record struct {
	Kind      Kind              `json:"kind"`
	Key       string            `json:"key,omitempty"`
	Value     any               `json:"value,omitempty"`
	Timestamp time.Time         `json:"timestamp,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
	RouteTo   []string          `json:"routeTo,omitempty"`
}

func Data(key string, value any) Record {
	return Record{Kind: KindData, Key: key, Value: value, Timestamp: time.Now()}
}

func DataAt(key string, value any, ts time.Time) Record {
	return Record{Kind: KindData, Key: key, Value: value, Timestamp: ts}
}

func Watermark(ts time.Time) Record {
	return Record{Kind: KindWatermark, Timestamp: ts}
}

func Barrier(id string) Record {
	return Record{Kind: KindBarrier, Meta: map[string]string{"checkpoint": id}, Timestamp: time.Now()}
}

func WithMeta(rec Record, key, value string) Record {
	clone := rec.Clone()
	if clone.Meta == nil {
		clone.Meta = make(map[string]string, 1)
	}
	clone.Meta[key] = value
	return clone
}

func RouteTo(rec Record, targets ...string) Record {
	clone := rec.Clone()
	clone.RouteTo = append([]string(nil), targets...)
	return clone
}

func (r Record) Clone() Record {
	clone := r
	if len(r.Meta) > 0 {
		clone.Meta = make(map[string]string, len(r.Meta))
		for k, v := range r.Meta {
			clone.Meta[k] = v
		}
	}
	if len(r.RouteTo) > 0 {
		clone.RouteTo = append([]string(nil), r.RouteTo...)
	}
	return clone
}

func (r Record) IsControl() bool {
	return r.Kind == KindWatermark || r.Kind == KindBarrier
}

func (r Record) IsData() bool {
	return r.Kind == KindData
}
