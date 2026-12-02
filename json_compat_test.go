package dalgo2openvaultdb

import (
	"bytes"
	"context"
	json "encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/datarights"
	dalrecord "github.com/dal-go/record"
	"github.com/dal-go/record/update"
	"github.com/openvaultdb/openvaultdb-go/pkg/providerreads"
	"unicode/utf8"
)

// Frozen V1 boundary oracles from main 21796326. Keep these independent of
// the native implementation: acceptance, raw bytes and update presence are
// security/wire contracts, not only successful round trips.
func legacyValidateStrictObject(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := legacyScanStrictJSON(d); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil || object == nil {
		return errors.New("expected JSON object")
	}
	return nil
}

func legacyScanStrictJSON(d *json.Decoder) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	if delim == '{' {
		keys := map[string]bool{}
		for d.More() {
			// Inside an object the decoder only yields string keys.
			keyToken, err := d.Token()
			if err != nil {
				return err
			}
			key := keyToken.(string)
			if keys[key] {
				return errors.New("duplicate JSON object key")
			}
			keys[key] = true
			if err := legacyScanStrictJSON(d); err != nil {
				return err
			}
		}
	} else {
		// d.Token never yields a closing delimiter here, so this is '['.
		for d.More() {
			if err := legacyScanStrictJSON(d); err != nil {
				return err
			}
		}
	}
	_, err = d.Token()
	return err
}

func legacyDecodeQueryFields(body []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(body))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("query response must be an object")
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, err
		}
		name := key.(string)
		if _, exists := fields[name]; exists {
			return nil, fmt.Errorf("duplicate query response field")
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return nil, err
		}
		fields[name] = raw
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("extra query response value")
	}
	return fields, nil
}

func legacyHasDuplicateMetadataKeys(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	var visit func() bool
	visit = func() bool {
		token, _ := d.Token()
		switch token {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				key, _ := d.Token()
				name := key.(string)
				if seen[name] {
					return true
				}
				seen[name] = true
				if visit() {
					return true
				}
			}
			_, _ = d.Token()
		case json.Delim('['):
			for d.More() {
				if visit() {
					return true
				}
			}
			_, _ = d.Token()
		}
		return false
	}
	return visit()
}

func TestJSONCompatibilityScanners(t *testing.T) {
	corpus := []string{
		`{}`, `null`, `[]`, `1`, ``, `{`, `{"x":`, `{"x":[1,}`, `{} {}`, `{} trailing`,
		`{"x":1,"x":2}`, `{"x":{"a":1,"a":2}}`, `{"x":{"a":1,"\u0061":2}}`,
		`{"x":[{"a":1,"a":2}]}`, `{"records":null}`, `{"records":[],"unknown":true}`,
		`{"records":[{"data":{"n":9007199254740993,"x":1e1000}}]}`,
		`{"x":"\ud800"}`, `{"\ud800":1,"\ufffd":2}`, "{\"x\":\"\xff\"}",
		`{"a":{"b":1,"b":2},"records":[]}`, `{"x": { "b" : 1, "a" : 2 }}`,
	}
	for _, depth := range []int{9998, 9999, 10000} {
		corpus = append(corpus, `{"x":`+strings.Repeat(`[`, depth)+`0`+strings.Repeat(`]`, depth)+`}`)
	}
	for i, body := range corpus {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			oldErr, newErr := legacyValidateStrictObject([]byte(body)), validateStrictObject([]byte(body))
			if (oldErr == nil) != (newErr == nil) {
				t.Fatalf("strict acceptance changed: old=%v new=%v", oldErr, newErr)
			}
			oldFields, oldErr := legacyDecodeQueryFields([]byte(body))
			newFields, newErr := decodeQueryFields([]byte(body))
			if (oldErr == nil) != (newErr == nil) {
				t.Fatalf("query acceptance changed: old=%v new=%v", oldErr, newErr)
			}
			if oldErr == nil && !reflect.DeepEqual(oldFields, newFields) {
				t.Fatal("query raw values changed")
			}
			if json.Valid([]byte(body)) && len(body) < 10000 {
				if legacyHasDuplicateMetadataKeys([]byte(body)) != hasDuplicateMetadataKeys([]byte(body)) {
					t.Fatal("metadata duplicate verdict changed")
				}
			}
		})
	}
}

func TestJSONCompatibilityWireBytes(t *testing.T) {
	updates := []update.Update{
		update.ByFieldName("null", nil), update.ByFieldName("false", false), update.ByFieldName("zero", 0),
		update.ByFieldName("empty", ""), update.ByFieldName("slice", []string(nil)), update.ByFieldName("map", map[string]any(nil)),
		update.ByFieldName("html", "<>&\u2028\u2029"), update.DeleteByFieldName("deleted"),
		update.ByFieldName("timestamp", update.ServerTimestamp), update.ByFieldPath(update.FieldPath{"a", "b"}, dal.Increment(5)),
	}
	oldWire := make([]wireUpdate, 0, len(updates))
	for _, u := range updates {
		w, err := legacyConvertUpdate(u)
		if err != nil {
			t.Fatal(err)
		}
		oldWire = append(oldWire, w)
	}
	want, err := json.Marshal(oldWire)
	if err != nil {
		t.Fatal(err)
	}
	got, err := marshalUpdates(updates, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("update bytes changed:\nold %s\nnew %s", want, got)
	}
	if !bytes.Contains(got, []byte(`"fieldName":"null","value":null`)) {
		t.Fatalf("explicit null lost: %s", got)
	}
	for _, value := range []any{
		wireQuery{Collection: "docs"}, wireQuery{Collection: "docs", KeysOnly: true, Limit: 2},
		[]txOp{{Op: "set", Key: "docs/1", Data: json.RawMessage(`null`)}, {Op: "delete", Key: "docs/2"}, {Op: "update", Key: "docs/3", Updates: got}},
		map[string]any{"z": nil, "a": []string(nil), "b": map[string]any(nil), "html": "<>&"},
	} {
		want, oldErr := json.Marshal(value)
		got, newErr := jsonv2.Marshal(value, json.DefaultOptionsV1())
		if (oldErr == nil) != (newErr == nil) || !bytes.Equal(want, got) {
			t.Fatalf("wire bytes changed: old=%s/%v new=%s/%v", want, oldErr, got, newErr)
		}
	}
}

func TestJSONCompatibilityRecordAndProjection(t *testing.T) {
	for i, body := range []string{
		`{"data":{"n":9007199254740993,"nil":null,"html":"<>&"}}`,
		`{"DATA":{"A":1,"a":2},"unknown":true}`, `{"data":null}`,
		`{"data":{"a":1,"a":2}}`, `{"data":{"text":"\ud800"}}`,
		`{"data":{"n":1e1000}}`, `{"data":[]} `, `{"data":{}} {}`, `{"data":`,
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			oldData, newData := map[string]any{}, map[string]any{}
			var wrapper struct {
				Data json.RawMessage `json:"data"`
			}
			oldErr := json.Unmarshal([]byte(body), &wrapper)
			if oldErr == nil {
				oldErr = json.Unmarshal(wrapper.Data, &oldData)
			}
			rec := dalrecord.NewRecordWithData(dalrecord.NewKeyWithID("docs", "1"), &newData)
			rec.SetError(nil)
			newErr := unmarshalRecord([]byte(body), rec)
			if (oldErr == nil) != (newErr == nil) || !reflect.DeepEqual(oldData, newData) {
				t.Fatalf("record contract changed: old=%#v/%v new=%#v/%v", oldData, oldErr, newData, newErr)
			}
		})
	}
	data := json.RawMessage(`{"z":1,"n":9007199254740993,"html":"<>&","nested": { "b":2, "a":1 },"nil":null}`)
	projection := []projectedField{{source: "n", output: "n"}, {source: "nested", output: "obj"}, {source: "nil", output: "nil"}, {source: "html", output: "html"}}
	oldFields := map[string]json.RawMessage{}
	if err := json.Unmarshal(data, &oldFields); err != nil {
		t.Fatal(err)
	}
	oldTrimmed := map[string]json.RawMessage{}
	for _, f := range projection {
		oldTrimmed[f.output] = oldFields[f.source]
	}
	want, err := json.Marshal(oldTrimmed)
	if err != nil {
		t.Fatal(err)
	}
	got, err := projectJSONData(data, projection)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("projection bytes changed: old=%s new=%s", want, got)
	}
}

func TestJSONCompatibilityTransactionBytes(t *testing.T) {
	ops := []txOp{{Op: "set", Key: "docs/1", Data: json.RawMessage(`null`)}, {Op: "delete", Key: "docs/2"}, {Op: "update", Key: "docs/3", Updates: json.RawMessage(`[{"fieldName":"nil","value":null}]`)}}
	message := "<>&\u2028"
	oldOps, err := json.Marshal(ops)
	if err != nil {
		t.Fatal(err)
	}
	oldMessage, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte(`{"message":`), oldMessage...)
	want = append(want, []byte(`,"ops":`)...)
	want = append(want, oldOps...)
	want = append(want, '}')
	var got []byte
	tx := readwriteTx{ops: ops, opts: &txOptions{message: message}, c: &httpClient{baseURL: "http://synthetic.invalid", databaseID: "test", client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got, err = io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}}}
	if err := tx.commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("transaction bytes changed: old=%s new=%s", want, got)
	}
}

// Frozen V1 update-value encoder, including nil and transform payloads.
func legacyConvertUpdate(u update.Update) (wireUpdate, error) {
	wu := wireUpdate{}

	// Populate field name or path.
	if fp := u.FieldPath(); len(fp) > 0 {
		wu.FieldPath = []string(fp)
	} else {
		wu.FieldName = u.FieldName()
	}

	v := u.Value()

	// Check for sentinel values first.
	switch v {
	case update.DeleteField:
		wu.Delete = true
		return wu, nil
	case update.ServerTimestamp:
		wu.ServerTimestamp = true
		return wu, nil
	}

	// Check for a Transform.
	if t, ok := dal.IsTransform(v); ok {
		if t.Name() == "increment" {
			wu.Transform = "increment"
			raw, err := json.Marshal(t.Value())
			if err != nil {
				return wireUpdate{}, fmt.Errorf("marshal increment value: %w", err)
			}
			wu.Value = raw
			return wu, nil
		}
		return wireUpdate{}, fmt.Errorf("unsupported transform: %s", t.Name())
	}

	// Plain value.
	raw, err := json.Marshal(v)
	if err != nil {
		return wireUpdate{}, fmt.Errorf("marshal update value for field %q: %w", wu.FieldName, err)
	}
	wu.Value = raw
	return wu, nil
}

// Frozen V1 caller error path from the same base.
func legacyNewQueryRecordsReader(body []byte, q dal.StructuredQuery) (dal.RecordsReader, error) {
	projection, err := queryProjection(q)
	if err != nil {
		return nil, err
	}
	fields, err := legacyDecodeQueryFields(body)
	if err != nil {
		return nil, fmt.Errorf("parse query response: %w", err)
	}
	metadata, evidence, err := legacyQueryResponseMetadata(fields, nil)
	if err != nil {
		return nil, err
	}
	return legacyRecordsReaderFromFields(fields, q, projection, metadata, evidence, false)
}

// Frozen V1 caller error path from the same base.
func legacyRecordsReaderFromFields(fields map[string]json.RawMessage, q dal.StructuredQuery, projection []projectedField, metadata datarights.QueryMetadata, evidence json.RawMessage, required bool) (dal.RecordsReader, error) {
	var records []wireQueryRecord
	if err := json.Unmarshal(fields["records"], &records); err != nil {
		return nil, fmt.Errorf("parse query records: %w", err)
	}

	intoRec := func() dalrecord.Record { return q.IntoRecord() }
	if q.IntoRecord() == nil {
		intoRec = nil
	}

	keysOnly := q.IntoRecord() == nil && len(projection) == 0 && q.IDKind() != reflect.Invalid

	reader := &queryRecordsReader{
		records:    records,
		intoRec:    intoRec,
		idKind:     q.IDKind(),
		keysOnly:   keysOnly,
		projection: projection,
	}
	if metadata.SourceRights != nil || metadata.UsedSourceIDs != nil || len(evidence) != 0 {
		return &queryMetadataReader{RecordsReader: reader, metadata: metadata.Clone(), evidence: append(json.RawMessage(nil), evidence...), required: required}, nil
	}
	return reader, nil
}

// Frozen V1 caller error path from the same base.
func legacyQueryResponseMetadata(fields map[string]json.RawMessage, required *requiredProviderReads) (datarights.QueryMetadata, json.RawMessage, error) {
	// Keep the existing omitted/known-empty contract and validate null arrays.
	// Omitted fields must remain omitted, rather than being encoded as null.
	metadataFields := make(map[string]json.RawMessage)
	for _, name := range []string{"sourceRights", "usedSourceIds"} {
		if value, ok := fields[name]; ok {
			if !utf8.Valid(value) || !validMetadataEscapes(value) || legacyHasDuplicateMetadataKeys(value) {
				return datarights.QueryMetadata{}, nil, fmt.Errorf("invalid or duplicate metadata field")
			}
			metadataFields[name] = value
		}
	}
	raw, _ := json.Marshal(metadataFields)
	var metadata datarights.QueryMetadata
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return metadata, nil, fmt.Errorf("query metadata: %w", err)
	}
	evidence := fields["providerReads"]
	var envelope *providerreads.Envelope
	if len(evidence) != 0 {
		e, err := providerreads.Decode(evidence)
		if err != nil {
			return metadata, nil, fmt.Errorf("provider reads: %w", err)
		}
		envelope = &e
	}
	if required != nil {
		// Compare the full wire rights, including unknown fields, to admission;
		// decoding to the narrower DALgo carrier alone could discard information.
		var responseRights any
		if err := json.Unmarshal(fields["sourceRights"], &responseRights); err != nil {
			return metadata, nil, fmt.Errorf("required source rights: %w", err)
		}
		// The decoder has produced finite JSON values with valid UTF-8 strings.
		actual, _ := providerreads.Canonical(responseRights)
		expected, _ := providerreads.Canonical(required.plan.SourceRights)
		if !bytes.Equal(actual, expected) {
			return metadata, nil, fmt.Errorf("response rights preflight mismatch")
		}
		m := providerreads.Metadata{SourceRights: required.plan.SourceRights, UsedSourceIDs: metadata.UsedSourceIDs, ProviderReads: envelope}
		if err := providerreads.ValidateMetadata(m, required.plan, required.used); err != nil {
			return metadata, nil, fmt.Errorf("provider reads: %w", err)
		}
	}
	return metadata, evidence, nil
}

// Frozen V1 caller error path from the same base.
func legacyUnmarshalRecord(body []byte, record dalrecord.Record) error {
	var wrapper struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &wrapper); err != nil {
		return fmt.Errorf("parse record response: %w", err)
	}
	if err := json.Unmarshal(wrapper.Data, record.Data()); err != nil {
		return fmt.Errorf("unmarshal record data: %w", err)
	}
	return nil
}

// Compare the entire returned chain, not merely success/failure or Error text.
func sameCallerError(t *testing.T, got, want error) {
	t.Helper()
	for got != nil || want != nil {
		if got == nil || want == nil || reflect.TypeOf(got) != reflect.TypeOf(want) || got.Error() != want.Error() {
			t.Fatalf("error changed: got %T:%v want %T:%v", got, got, want, want)
		}
		switch old := want.(type) {
		case *json.SyntaxError:
			if got.(*json.SyntaxError).Offset != old.Offset {
				t.Fatalf("syntax offset changed: got %d want %d", got.(*json.SyntaxError).Offset, old.Offset)
			}
		case *json.UnmarshalTypeError:
			if !reflect.DeepEqual(got, old) {
				t.Fatalf("typed error changed: got %#v want %#v", got, old)
			}
		case *json.UnsupportedTypeError:
			if got.(*json.UnsupportedTypeError).Type != old.Type {
				t.Fatal("unsupported type changed")
			}
		}
		for _, sentinel := range []error{io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe} {
			if errors.Is(got, sentinel) != errors.Is(want, sentinel) {
				t.Fatalf("error identity changed for %v", sentinel)
			}
		}
		got, want = errors.Unwrap(got), errors.Unwrap(want)
	}
}

func TestJSONCompatibilityCallerErrors(t *testing.T) {
	query := colFrom("docs").SelectKeysOnly(reflect.String)
	bodies := []string{``, `{`, `[]`, `null`, `{"records":[}`, `{"records":`, `{"records":[]`, `{"records":[]]`,
		`{"records":[],}`, `{"records":[]}{}`, `{"x":"`, `{"x":tru`, `{"x":1e`, `{"x":}`, `{"records":[],"unknown":1}`,
		`{"records":[],"records":[}`, `{"records":[],"sourceRights":[}`, `{"records":[{},],"sourceRights":null}`,
		`{"records":[{"data":{"bad":]}}],"sourceRights":[]}`, `{"records":1}`, `{"records":[{"key":2}]}`,
		`{"records":[{"key":"docs/1","data":{}}],"sourceRights":null}`, `{"records":[{"key":"docs/1"}],"usedSourceIds":null}`,
	}
	doc := `{"records":[{"key":"docs/1","data":{"text":"é😀","n":1.25}}],"unknown":true}`
	for i := 0; i <= len(doc); i++ {
		bodies = append(bodies, doc[:i])
	}
	for _, depth := range []int{9998, 10000} {
		bodies = append(bodies, `{"records":`+strings.Repeat(`[`, depth)+`0`+strings.Repeat(`]`, depth)+`}`)
	}
	for i, body := range bodies {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			oldReader, oldErr := legacyNewQueryRecordsReader([]byte(body), query)
			newReader, newErr := newQueryRecordsReader([]byte(body), query)
			sameCallerError(t, newErr, oldErr)
			if oldReader != nil {
				_ = oldReader.Close()
			}
			if newReader != nil {
				_ = newReader.Close()
			}
		})
	}
	// GET's concrete wrapped semantic/syntax errors, including case and trailing input.
	for i, body := range []string{`{`, `{"data":`, `{"data":1}`, `{"DATA":{"n":1e1000}}`, `{"data":{}} {}`, `{"data":{"n":"bad"}}`} {
		t.Run(fmt.Sprintf("get%d", i), func(t *testing.T) {
			a, b := struct{ N int }{}, struct{ N int }{}
			old := dalrecord.NewRecordWithData(dalrecord.NewKeyWithID("docs", "1"), &a)
			old.SetError(nil)
			got := dalrecord.NewRecordWithData(dalrecord.NewKeyWithID("docs", "1"), &b)
			got.SetError(nil)
			sameCallerError(t, unmarshalRecord([]byte(body), got), legacyUnmarshalRecord([]byte(body), old))
		})
	}
	for _, value := range []any{make(chan int), json.RawMessage(`{"bad":`)} {
		u := update.ByFieldName("bad", value)
		_, want := legacyConvertUpdate(u)
		_, got := marshalUpdates([]update.Update{u}, nil)
		sameCallerError(t, got, want)
	}
	ops := []txOp{{Op: "set", Key: "docs/1", Data: json.RawMessage(`{"bad":`)}}
	_, err := json.Marshal(ops)
	want := fmt.Errorf("marshal batch ops: %w", err)
	tx := readwriteTx{ops: ops, opts: &txOptions{}}
	sameCallerError(t, tx.commit(context.Background()), want)
}

func TestJSONCompatibilityQueryReaderErrors(t *testing.T) {
	for i, data := range []string{`[]`, `{"Count":"bad"}`, `{"Count":1e1000}`, `{"Count":null}`, `{"COUNT":1.5}`} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			var oldValue struct{ Count int }
			want := json.Unmarshal([]byte(data), &oldValue)
			if want != nil {
				want = fmt.Errorf("unmarshal query record data: %w", want)
			}
			q := colFrom("docs").SelectIntoRecord(func() dalrecord.Record {
				return dalrecord.NewRecordWithData(dalrecord.NewKeyWithID("docs", "1"), &struct{ Count int }{})
			})
			reader, err := newQueryRecordsReader([]byte(`{"records":[{"key":"docs/1","data":`+data+`}]}`), q)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = reader.Close() }()
			_, got := reader.Next()
			sameCallerError(t, got, want)
		})
	}
}
