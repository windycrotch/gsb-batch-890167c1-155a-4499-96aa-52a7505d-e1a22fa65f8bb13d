package handler

import (
	"reflect"
	"testing"
)

func TestParseSourceList(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{name: "empty", in: nil, want: nil},
		{name: "repeated", in: []string{"netease", "qq"}, want: []string{"netease", "qq"}},
		{name: "comma separated", in: []string{"netease,qq"}, want: []string{"netease", "qq"}},
		{name: "mixed with duplicates", in: []string{" Netease ", "qq,netease"}, want: []string{"netease", "qq"}},
		{name: "blank entries dropped", in: []string{"", " , kugou"}, want: []string{"kugou"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := parseSourceList(test.in); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("parseSourceList(%v) = %v, want %v", test.in, got, test.want)
			}
		})
	}
}
