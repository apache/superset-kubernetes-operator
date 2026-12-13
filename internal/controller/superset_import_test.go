/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

func TestSupersetVersionAtLeast(t *testing.T) {
	cases := []struct {
		version string
		want    bool
	}{
		{"6.1.0", true},
		{"6.1", true},
		{"v6.1.0", true},
		{"6.2.0", true},
		{"7.0.0", true},
		{"6.1.0-rc1", true},
		{"6.0.9", false},
		{"5.9.9", false},
		{"latest", false},
		{"6", false},
		{"", false},
		{"x.y.z", false},
		{"6.x", false},
	}
	for _, tc := range cases {
		t.Run(tc.version, func(t *testing.T) {
			if got := supersetVersionAtLeast(tc.version, 6, 1); got != tc.want {
				t.Errorf("supersetVersionAtLeast(%q, 6, 1) = %v, want %v", tc.version, got, tc.want)
			}
		})
	}
}

func TestResolveWebServerImage(t *testing.T) {
	cases := map[string]struct {
		mutate      func(*supersetv1alpha1.Superset)
		wantImage   string
		wantVersion string
	}{
		"top-level image": {
			mutate: func(p *supersetv1alpha1.Superset) {
				p.Spec.Image = supersetv1alpha1.ImageSpec{Repository: "r/s", Tag: "6.1.0"}
			},
			wantImage:   "r/s:6.1.0",
			wantVersion: "6.1.0",
		},
		"default repository and tag": {
			mutate:      func(p *supersetv1alpha1.Superset) { p.Spec.Image = supersetv1alpha1.ImageSpec{} },
			wantImage:   "apachesuperset.docker.scarf.sh/apache/superset:latest",
			wantVersion: "latest",
		},
		"web server overrides both": {
			mutate: func(p *supersetv1alpha1.Superset) {
				p.Spec.WebServer.Image = &supersetv1alpha1.ImageOverrideSpec{Repository: new("other/s"), Tag: new("7.0.0")}
			},
			wantImage:   "other/s:7.0.0",
			wantVersion: "7.0.0",
		},
		"web server overrides tag only": {
			mutate: func(p *supersetv1alpha1.Superset) {
				p.Spec.Image = supersetv1alpha1.ImageSpec{Repository: "r/s", Tag: "6.0.0"}
				p.Spec.WebServer.Image = &supersetv1alpha1.ImageOverrideSpec{Tag: new("6.1.0")}
			},
			wantImage:   "r/s:6.1.0",
			wantVersion: "6.1.0",
		},
		"no web server": {
			mutate: func(p *supersetv1alpha1.Superset) {
				p.Spec.Image = supersetv1alpha1.ImageSpec{Repository: "r/s", Tag: "6.0.0"}
				p.Spec.WebServer = nil
			},
			wantImage:   "r/s:6.0.0",
			wantVersion: "6.0.0",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			parent, _ := importTestParent("parent")
			tc.mutate(parent)
			image, version := resolveWebServerImage(parent)
			if image != tc.wantImage || version != tc.wantVersion {
				t.Errorf("got (%q, %q), want (%q, %q)", image, version, tc.wantImage, tc.wantVersion)
			}
		})
	}
}

func importTestDatabase() *supersetv1alpha1.SupersetDatabase {
	uri := importTestSelector("db-uri", "uri")
	return &supersetv1alpha1.SupersetDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"},
		Spec: supersetv1alpha1.SupersetDatabaseSpec{
			SupersetRef: supersetv1alpha1.SupersetRef{Name: "parent"},
			APIAuth: supersetv1alpha1.SupersetAPIAuthSpec{
				UsernameFrom: importTestSelector("api", "user"),
				PasswordFrom: importTestSelector("api", "pass"),
			},
			Name:    "analytics",
			Engine:  new("postgresql"),
			URIFrom: &uri,
		},
		Status: supersetv1alpha1.SupersetDatabaseStatus{UUID: new("db-uuid")},
	}
}

func TestBuildDatabaseImportInput(t *testing.T) {
	parent, _ := importTestParent("parent")

	t.Run("uriFrom with defaults", func(t *testing.T) {
		in, err := buildDatabaseImportInput(importTestDatabase(), parent, "")
		if err != nil {
			t.Fatal(err)
		}
		if in.Kind != "database" || in.Image != "apache/superset:latest" {
			t.Errorf("unexpected kind/image: %q %q", in.Kind, in.Image)
		}
		svcName, _ := webServerServiceRef(parent)
		if want := "http://" + svcName + ":8088"; in.URL != want || in.Settings["endpoint"] != want {
			t.Errorf("endpoint = %q / %q, want %q", in.URL, in.Settings["endpoint"], want)
		}
		wantSettings := map[string]string{"kind": "database", "name": "analytics", "engine": "postgresql", "uuid": "db-uuid"}
		for k, v := range wantSettings {
			if in.Settings[k] != v {
				t.Errorf("settings[%q] = %q, want %q", k, in.Settings[k], v)
			}
		}
		for _, k := range []string{"allow_dml", "allow_file_upload", "expose_in_sqllab", "impersonate_user", "host"} {
			if _, ok := in.Settings[k]; ok {
				t.Errorf("settings[%q] should be unset when its field is nil", k)
			}
		}
		for _, k := range []string{"SUPERSET_USERNAME", "SUPERSET_PASSWORD", "DATABASE_URI"} {
			if in.Secrets[k] == nil {
				t.Errorf("missing secret %q", k)
			}
		}
		if got := in.Secrets["DATABASE_URI"]; got.Name != "db-uri" || got.Key != "uri" {
			t.Errorf("DATABASE_URI = %+v", got)
		}
	})

	t.Run("explicit endpoint is used", func(t *testing.T) {
		in, err := buildDatabaseImportInput(importTestDatabase(), parent, "http://custom:9000")
		if err != nil {
			t.Fatal(err)
		}
		if in.URL != "http://custom:9000" || in.Settings["endpoint"] != "http://custom:9000" {
			t.Errorf("endpoint not honored: %q", in.URL)
		}
	})

	t.Run("structured connection and flags", func(t *testing.T) {
		db := importTestDatabase()
		db.Spec.URIFrom = nil
		sel := importTestSelector("conn", "host")
		pw := importTestSelector("conn", "pw")
		db.Spec.Connection = &supersetv1alpha1.DatabaseConnectionSpec{
			Host: new("pg"), Port: new(int32(5432)), Database: new("sales"), Username: new("admin"),
			HostFrom: &sel, PasswordFrom: &pw,
		}
		db.Spec.AllowDml = new(true)
		db.Spec.FileUpload = new(false)
		db.Spec.ExposeInSqllab = new(true)
		db.Spec.ImpersonateUser = new(false)
		db.Spec.SSHTunnelFrom = &sel
		db.Spec.SSHTunnelPasswordFrom = &pw

		in, err := buildDatabaseImportInput(db, parent, "")
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"host": "pg", "port": "5432", "database": "sales", "username": "admin",
			"allow_dml": "true", "allow_file_upload": "false", "expose_in_sqllab": "true", "impersonate_user": "false",
		}
		for k, v := range want {
			if in.Settings[k] != v {
				t.Errorf("settings[%q] = %q, want %q", k, in.Settings[k], v)
			}
		}
		for _, k := range []string{"DB_HOST", "DB_PASSWORD", "SSH_TUNNEL", "SSH_TUNNEL_PASSWORD"} {
			if in.Secrets[k] == nil {
				t.Errorf("missing secret %q", k)
			}
		}
		if _, ok := in.Secrets["DATABASE_URI"]; ok {
			t.Error("DATABASE_URI must not be set without uriFrom")
		}
		if in.Secrets["DB_HOST"] == &sel {
			t.Error("secret selectors must be copied, not aliased")
		}
	})

	t.Run("encryptedExtraFrom", func(t *testing.T) {
		db := importTestDatabase()
		db.Spec.EncryptedExtraFrom = []supersetv1alpha1.SecretJSONPathSpec{
			{JSONPath: "$.credentials", ValueFrom: importTestSelector("extra", "creds")},
			{JSONPath: "$.token", ValueFrom: importTestSelector("extra", "token")},
		}
		p6, _ := importTestParent("parent")
		p6.Spec.Image.Tag = "6.1.0"
		in, err := buildDatabaseImportInput(db, p6, "")
		if err != nil {
			t.Fatal(err)
		}
		if in.Settings["encrypted_extra_path_0"] != "$.credentials" || in.Settings["encrypted_extra_path_1"] != "$.token" {
			t.Errorf("unexpected paths: %v", in.Settings)
		}
		if in.Secrets["ENCRYPTED_EXTRA_1"] == nil || in.Secrets["ENCRYPTED_EXTRA_1"].Key != "token" {
			t.Errorf("unexpected ENCRYPTED_EXTRA_1: %+v", in.Secrets["ENCRYPTED_EXTRA_1"])
		}

		p5, _ := importTestParent("parent")
		p5.Spec.Image.Tag = "6.0.0"
		if _, err := buildDatabaseImportInput(db, p5, ""); err == nil || !strings.Contains(err.Error(), "6.1.0") {
			t.Errorf("expected version error, got %v", err)
		}
	})

	errCases := map[string]struct {
		mutate  func(*supersetv1alpha1.SupersetDatabase)
		wantErr string
	}{
		"missing name": {func(d *supersetv1alpha1.SupersetDatabase) { d.Spec.Name = "" }, "name is required"},
		"plaintext password": {func(d *supersetv1alpha1.SupersetDatabase) {
			d.Spec.Connection = &supersetv1alpha1.DatabaseConnectionSpec{Password: new("secret")}
		}, "plaintext database password"},
		"neither connection nor uri": {func(d *supersetv1alpha1.SupersetDatabase) { d.Spec.URIFrom = nil }, "connection or uriFrom"},
	}
	for name, tc := range errCases {
		t.Run(name, func(t *testing.T) {
			db := importTestDatabase()
			tc.mutate(db)
			if _, err := buildDatabaseImportInput(db, parent, ""); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}

	t.Run("nil arguments", func(t *testing.T) {
		if _, err := buildDatabaseImportInput(nil, parent, ""); err == nil {
			t.Error("expected error for nil database")
		}
		if _, err := buildDatabaseImportInput(importTestDatabase(), nil, ""); err == nil {
			t.Error("expected error for nil parent")
		}
	})
}

func importTestDataset() *supersetv1alpha1.SupersetDataset {
	return &supersetv1alpha1.SupersetDataset{
		ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "default"},
		Spec: supersetv1alpha1.SupersetDatasetSpec{
			SupersetRef: supersetv1alpha1.SupersetRef{Name: "parent"},
			DatabaseRef: supersetv1alpha1.SupersetDatabaseRef{Name: "db"},
			APIAuth: supersetv1alpha1.SupersetAPIAuthSpec{
				UsernameFrom: importTestSelector("api", "user"),
				PasswordFrom: importTestSelector("api", "pass"),
			},
			TableName: "orders",
		},
		Status: supersetv1alpha1.SupersetDatasetStatus{UUID: new("ds-uuid")},
	}
}

func TestBuildDatasetImportInput(t *testing.T) {
	parent, _ := importTestParent("parent")

	t.Run("physical table", func(t *testing.T) {
		in, err := buildDatasetImportInput(importTestDataset(), importTestDatabase(), parent, "http://svc:8088")
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"kind": "dataset", "table_name": "orders", "database_uuid": "db-uuid", "uuid": "ds-uuid", "endpoint": "http://svc:8088",
		}
		for k, v := range want {
			if in.Settings[k] != v {
				t.Errorf("settings[%q] = %q, want %q", k, in.Settings[k], v)
			}
		}
		for _, k := range []string{"sql", "schema", "catalog", "extra"} {
			if _, ok := in.Settings[k]; ok {
				t.Errorf("settings[%q] should be unset", k)
			}
		}
		if len(in.Secrets) != 2 || in.Secrets["SUPERSET_USERNAME"] == nil || in.Secrets["SUPERSET_PASSWORD"] == nil {
			t.Errorf("unexpected secrets %v", in.Secrets)
		}
	})

	t.Run("virtual dataset with optional fields and default endpoint", func(t *testing.T) {
		ds := importTestDataset()
		ds.Spec.SQL, ds.Spec.Schema, ds.Spec.Catalog, ds.Spec.Extra = new("select 1"), new("public"), new("main"), new(`{"a":1}`)
		in, err := buildDatasetImportInput(ds, importTestDatabase(), parent, "")
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range map[string]string{"sql": "select 1", "schema": "public", "catalog": "main", "extra": `{"a":1}`} {
			if in.Settings[k] != v {
				t.Errorf("settings[%q] = %q, want %q", k, in.Settings[k], v)
			}
		}
		if !strings.HasPrefix(in.URL, "http://") || !strings.HasSuffix(in.URL, ":8088") {
			t.Errorf("default endpoint = %q", in.URL)
		}
	})

	t.Run("errors", func(t *testing.T) {
		ds := importTestDataset()
		ds.Spec.TableName = ""
		if _, err := buildDatasetImportInput(ds, importTestDatabase(), parent, ""); err == nil {
			t.Error("expected error for empty tableName")
		}
		if _, err := buildDatasetImportInput(nil, importTestDatabase(), parent, ""); err == nil {
			t.Error("expected error for nil dataset")
		}
		if _, err := buildDatasetImportInput(importTestDataset(), nil, parent, ""); err == nil {
			t.Error("expected error for nil database")
		}
		if _, err := buildDatasetImportInput(importTestDataset(), importTestDatabase(), nil, ""); err == nil {
			t.Error("expected error for nil parent")
		}
	})
}

func TestImportValueHelpers(t *testing.T) {
	if valueOrEmpty(nil) != "" || valueOrEmpty(new("x")) != "x" {
		t.Error("valueOrEmpty mismatch")
	}
	if int32String(nil) != "" || int32String(new(int32(42))) != "42" {
		t.Error("int32String mismatch")
	}
	target := map[string]*corev1.SecretKeySelector{}
	addSelector(target, "A", nil)
	if len(target) != 0 {
		t.Error("addSelector should skip nil selectors")
	}
	sel := importTestSelector("n", "k")
	addSelector(target, "A", &sel)
	if target["A"] == nil || target["A"] == &sel || target["A"].Name != "n" {
		t.Errorf("addSelector should store a copy, got %+v", target["A"])
	}
}
