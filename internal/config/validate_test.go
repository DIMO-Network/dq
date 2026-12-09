package config

import (
	"strings"
	"testing"
)

func TestSettingsValidate(t *testing.T) {
	valid := Settings{Port: 8080, GRPCPort: 8086, MonPort: 8888, DIMORegistryChainID: 137}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid settings rejected: %v", err)
	}

	cases := []struct {
		name string
		mut  func(*Settings)
	}{
		{"zero PORT", func(s *Settings) { s.Port = 0 }},
		{"negative PORT", func(s *Settings) { s.Port = -1 }},
		{"zero GRPC_PORT", func(s *Settings) { s.GRPCPort = 0 }},
		{"zero MON_PORT", func(s *Settings) { s.MonPort = 0 }},
		{"zero CHAIN_ID", func(s *Settings) { s.DIMORegistryChainID = 0 }},
		{"CORS origin with a path", func(s *Settings) { s.CORSAllowedOrigins = "https://login.dev.dimo.org/" }},
		{"CORS wildcard", func(s *Settings) { s.CORSAllowedOrigins = "*" }},
		{"CORS origin without a scheme", func(s *Settings) { s.CORSAllowedOrigins = "login.dev.dimo.org" }},
		{"CORS origin in upper case", func(s *Settings) { s.CORSAllowedOrigins = "https://Login.dev.dimo.org" }},
		{"DUCKLAKE_VERSION major only", func(s *Settings) { s.DuckLakeVersion = "1" }},
		{"DUCKLAKE_VERSION unknown minor", func(s *Settings) { s.DuckLakeVersion = "1.2" }},
		{"DUCKLAKE_VERSION pre-1.0", func(s *Settings) { s.DuckLakeVersion = "0.3" }},
		{"DUCKLAKE_VERSION v prefix", func(s *Settings) { s.DuckLakeVersion = "v1.0" }},
		{"DUCKLAKE_VERSION latest", func(s *Settings) { s.DuckLakeVersion = "latest" }},
		{"DUCKLAKE_VERSION trailing space", func(s *Settings) { s.DuckLakeVersion = "1.0 " }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := valid
			c.mut(&s)
			if err := s.Validate(); err == nil {
				t.Errorf("%s: expected a validation error, got nil", c.name)
			}
		})
	}
}

func TestSettingsCORSOrigins(t *testing.T) {
	s := Settings{CORSAllowedOrigins: " https://login.dev.dimo.org , http://localhost:3000,"}
	got := s.CORSOrigins()
	want := []string{"https://login.dev.dimo.org", "http://localhost:3000"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("CORSOrigins() = %q, want %q", got, want)
	}
	s.Port, s.GRPCPort, s.MonPort, s.DIMORegistryChainID = 8080, 8086, 8888, 137
	if err := s.Validate(); err != nil {
		t.Fatalf("valid origins rejected: %v", err)
	}
	if got := (&Settings{}).CORSOrigins(); len(got) != 0 {
		t.Fatalf("unset CORS_ALLOWED_ORIGINS = %q, want none", got)
	}
}

// DUCKLAKE_VERSION guards the catalog shared with din, so a bad value must fail
// at config load, by name, instead of as a DuckLake ATTACH error in bootstrap.
func TestSettingsValidate_DuckLakeVersion(t *testing.T) {
	base := Settings{Port: 8080, GRPCPort: 8086, MonPort: 8888, DIMORegistryChainID: 137}
	for _, v := range []string{"", "1.0", "1.1"} {
		s := base
		s.DuckLakeVersion = v
		if err := s.Validate(); err != nil {
			t.Errorf("DUCKLAKE_VERSION %q rejected: %v", v, err)
		}
	}
	s := base
	s.DuckLakeVersion = "1.2"
	err := s.Validate()
	if err == nil || !strings.Contains(err.Error(), "DUCKLAKE_VERSION") || !strings.Contains(err.Error(), `"1.2"`) {
		t.Fatalf("want an error naming DUCKLAKE_VERSION and the bad value, got %v", err)
	}
}
