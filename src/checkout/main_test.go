// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"strings"
	"testing"
)

func TestParseBrokerList(t *testing.T) {
	cases := []struct {
		name string
		addr string
		want []string
	}{
		{
			name: "the single-broker default",
			addr: "kafka:9092",
			want: []string{"kafka:9092"},
		},
		{
			// The case that crash-looped checkout: one element holding the whole
			// list dials an address with too many colons in it.
			name: "the cluster overlay's list",
			addr: "kafka:9092,kafka-2:9092,kafka-3:9092",
			want: []string{"kafka:9092", "kafka-2:9092", "kafka-3:9092"},
		},
		{
			name: "spaces after the commas",
			addr: "kafka:9092, kafka-2:9092 , kafka-3:9092",
			want: []string{"kafka:9092", "kafka-2:9092", "kafka-3:9092"},
		},
		{
			name: "a trailing comma contributes no broker",
			addr: "kafka:9092,",
			want: []string{"kafka:9092"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseBrokerList(tc.addr)
			if len(got) != len(tc.want) {
				t.Fatalf("parseBrokerList(%q) = %v, want %v", tc.addr, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("parseBrokerList(%q) = %v, want %v", tc.addr, got, tc.want)
				}
			}
		})
	}
}

// Every element has to be dialable on its own, which is the property the previous
// code broke: net.Dial rejects "host:port,host:port" outright.
func TestParseBrokerListLeavesNoCommasBehind(t *testing.T) {
	for _, broker := range parseBrokerList("kafka:9092,kafka-2:9092,kafka-3:9092") {
		if strings.Contains(broker, ",") {
			t.Errorf("broker %q still holds a list", broker)
		}
		if strings.Count(broker, ":") != 1 {
			t.Errorf("broker %q is not a single host:port", broker)
		}
	}
}
