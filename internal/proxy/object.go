package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
)

// object is a JSON object that keeps its members' order and every value it is
// not told to change byte for byte. Key order carries meaning for models: a
// decision model reads the options of a question, and a chat model a tool's
// schema, in the order they are written.
type object []member

type member struct {
	key   string
	value json.RawMessage
}

// parseObject reads raw's members. Of a repeated key the last value stands, as
// in encoding/json.
func parseObject(raw []byte) (object, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil {
		return nil, err
	} else if tok != json.Delim('{') {
		return nil, errors.New("not a JSON object")
	}
	var o object
	at := make(map[string]int)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		m := member{key: tok.(string)} // object keys are strings
		if err := dec.Decode(&m.value); err != nil {
			return nil, err
		}
		if i, dup := at[m.key]; dup {
			o[i] = m
			continue
		}
		at[m.key] = len(o)
		o = append(o, m)
	}
	_, err := dec.Token()
	return o, err
}

func (o object) index(key string) int {
	return slices.IndexFunc(o, func(m member) bool { return m.key == key })
}

func (o *object) remove(key string) {
	*o = slices.DeleteFunc(*o, func(m member) bool { return m.key == key })
}

// merge copies src into o: nested objects merge, everything else in src
// replaces o's value in place. New keys are appended, sorted.
func (o *object) merge(src map[string]any) error {
	for _, k := range slices.Sorted(maps.Keys(src)) {
		i := o.index(k)
		var value json.RawMessage
		var err error
		if sub, ok := src[k].(map[string]any); ok && i >= 0 && (*o)[i].value[0] == '{' {
			var nested object
			if nested, err = parseObject((*o)[i].value); err == nil {
				if err = nested.merge(sub); err == nil {
					value, err = nested.encode()
				}
			}
		} else {
			value, err = json.Marshal(src[k])
		}
		if err != nil {
			return err
		}
		if i < 0 {
			*o = append(*o, member{k, value})
		} else {
			(*o)[i].value = value
		}
	}
	return nil
}

func (o object) encode() ([]byte, error) {
	var out bytes.Buffer
	out.WriteByte('{')
	for i, m := range o {
		if i > 0 {
			out.WriteByte(',')
		}
		key, err := json.Marshal(m.key)
		if err != nil {
			return nil, err
		}
		out.Write(key)
		out.WriteByte(':')
		out.Write(m.value)
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

// rewriteBody is the request body raw for another model name, with the
// operator's injected fields and without the dropped ones.
func rewriteBody(raw []byte, model string, injects []map[string]any, drop ...string) ([]byte, error) {
	o, err := parseObject(raw)
	if err != nil {
		return nil, err
	}
	for _, k := range drop {
		o.remove(k)
	}
	for _, inject := range injects {
		if len(inject) > 0 {
			if err := o.merge(normalize(inject).(map[string]any)); err != nil {
				return nil, err
			}
		}
	}
	if err := o.merge(map[string]any{"model": model}); err != nil {
		return nil, err
	}
	return o.encode()
}
