package names

import "testing"

func BenchmarkSnakeMapperObj2Table(b *testing.B) {
	m := SnakeMapper{}
	inputs := []string{"UserID", "CreatedAt", "OrganizationMember", "HTTPStatusCode", "already_snake"}
	b.ReportAllocs()
	for b.Loop() {
		for _, in := range inputs {
			_ = m.Obj2Table(in)
		}
	}
}

func BenchmarkGonicMapperObj2Table(b *testing.B) {
	m := NewGonicMapper()
	inputs := []string{"UserID", "HTTPURL", "APITokenUUID", "OrganizationMember", "CreatedAt"}
	b.ReportAllocs()
	for b.Loop() {
		for _, in := range inputs {
			_ = m.Obj2Table(in)
		}
	}
}

func BenchmarkSnakeMapperTable2Obj(b *testing.B) {
	m := SnakeMapper{}
	inputs := []string{"user_id", "created_at", "organization_member", "http_status_code"}
	b.ReportAllocs()
	for b.Loop() {
		for _, in := range inputs {
			_ = m.Table2Obj(in)
		}
	}
}
