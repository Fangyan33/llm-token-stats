package requestbody

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestSelectJSONPointer(t *testing.T) {
	s, err := Compile([]Selector{
		{"nested", "/meta/a~1b~0c/0"}, {"obj", "/object"}, {"arr", "/array"},
		{"number", "/number"}, {"false", "/false"}, {"empty", "/empty"},
		{"nul", "/null"}, {"missing", "/absent"}, {"bad_index", "/array/01"},
		{"zero", "/zero"}, {"empty_obj", "/empty_obj"}, {"empty_array", "/empty_array"},
		{"same_path", "/meta/a~1b~0c/0"},
	}, 24)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"meta":{"a/b~c":["中文\uD83D\uDE42"]}, "object" : { "k" : " a " }, "array": [0, true], "number": 123.450e+99, "false": false, "empty": "", "null": null, "zero": 0, "empty_obj": {}, "empty_array": []}`)
	_, got, err := s.Analyze(body)
	want := []Field{
		{"nested", "中文🙂"}, {"obj", `{"k":" a "}`}, {"arr", "[0,true]"},
		{"number", "123.450e+99"}, {"false", "false"}, {"empty", ""},
		{"zero", "0"}, {"empty_obj", "{}"}, {"empty_array", "[]"}, {"same_path", "中文🙂"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("selection = %#v, err = %v", got, err)
	}
	for _, invalid := range []string{`{"empty":"ok"} trailing`, `{"empty":"","empty":"dup"}`, `{"empty":"\ud800"}`, `{"empty":"ok", "x":`} {
		if _, got, err := s.Analyze([]byte(invalid)); err == nil || len(got) != 0 {
			t.Fatal("accepted invalid body")
		}
	}
}

func TestValuePrefixAndConfig(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{`"中文🙂abc"`, "中文"},
		{`"\u4e2d\u6587\ud83d\ude42"`, "中文"},
		{`"\uD83D\uDE42中\uD810\uDE42"`, "🙂中"},
		{`[  "中文🙂"  ]`, `["中`},
	} {
		if got := valuePrefix([]byte(tc.raw), 7); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.raw, got, tc.want)
		}
	}
	if valuePrefix([]byte(`"\u0001\u0002\u0003\ud83d\ude42rest"`), 2) != "\x01\x02" {
		t.Fatal("decoded byte limit")
	}
	for _, selectors := range [][]Selector{
		{{"", "/a"}}, {{"a", "/x"}, {"a", "/y"}}, {{"a", ""}}, {{"a", "/~2"}},
		{{"a", "/x~"}}, {{"a", strings.Repeat("/x", 65)}}, make([]Selector, MaxSelectors+1),
	} {
		if _, err := Compile(selectors, 1024); err == nil {
			t.Fatal("accepted invalid selectors")
		}
	}
}

func TestFitWithEscapingAndPriority(t *testing.T) {
	const fragment = `,"request_body":`
	first := "<\u0001🙂"
	values := []Field{{"z", first}, {"b", "中<&🙂"}, {"a", "low priority"}}
	want := map[string]string{"z": first, "b": "中<"}
	b, _ := json.Marshal(want)
	budget := len(fragment) + len(b)
	if got := Fit(values, budget); !reflect.DeepEqual(got, want) {
		t.Fatalf("fit = %#v", got)
	}
	if got := Fit(values, len(fragment)+len(`{"z":""}`)-1); got != nil {
		t.Fatalf("partial key: %#v", got)
	}
	long := strings.Repeat("<", MaxValueBytes)
	fitted := Fit([]Field{{"z", long}, {"a", "later"}}, MaxValueBytes-1500)
	encoded, _ := json.Marshal(fitted)
	if len(fragment)+len(encoded) > MaxValueBytes-1500 || len(fitted) != 1 || len(fitted["z"]) != (MaxValueBytes-1500-len(fragment)-len(`{"z":""}`))/6 {
		t.Fatal("event exceeded its remaining budget or lost field priority")
	}
}
