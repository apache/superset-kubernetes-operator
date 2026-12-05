//go:build integration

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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

// These specs exhaustively exercise the CRD's CEL (x-kubernetes-validations)
// rules that the original Integration suite did not already cover. CEL
// validation requires a real API server, so it belongs at the integration tier.
// Each spec starts from a CR that is valid except for the single field under
// test, so the rule named in the assertion is the one that fires.

// celValidationNS is the namespace all CEL-validation specs create CRs in.
const celValidationNS = "cel-validation-test"

func toUnstructuredSuperset(s *supersetv1alpha1.Superset) *unstructured.Unstructured {
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(s)
	Expect(err).NotTo(HaveOccurred())
	u := &unstructured.Unstructured{Object: object}
	u.SetAPIVersion(supersetv1alpha1.GroupVersion.String())
	u.SetKind("Superset")
	return u
}

// validDevSuperset returns a minimal valid Development-mode CR: inline secrets
// are permitted, lifecycle tasks disabled, no components. A clean baseline that
// satisfies every CEL rule.
func validDevSuperset(name string) *supersetv1alpha1.Superset {
	env := supersetv1alpha1.EnvironmentDevelopment
	return &supersetv1alpha1.Superset{
		Name: name, Namespace: celValidationNS,
		Spec: supersetv1alpha1.SupersetSpec{
			Image:       supersetv1alpha1.ImageSpec{Tag: "latest"},
			Environment: &env,
			SecretKey:   new("dev-test-key"),
			Metastore:   &supersetv1alpha1.MetastoreSpec{URI: new("postgresql+psycopg2://u:p@host/db")},
			Lifecycle:   &supersetv1alpha1.LifecycleSpec{Disabled: new(true)},
		},
	}
}

// validProdSuperset returns a minimal valid Production-mode CR: all secrets are
// referenced from Secrets (no inline), lifecycle disabled, no components.
func validProdSuperset(name string) *supersetv1alpha1.Superset {
	env := supersetv1alpha1.EnvironmentProduction
	return &supersetv1alpha1.Superset{
		Name: name, Namespace: celValidationNS,
		Spec: supersetv1alpha1.SupersetSpec{
			Image:         supersetv1alpha1.ImageSpec{Tag: "latest"},
			Environment:   &env,
			SecretKeyFrom: secretRef("app-secret", "secret-key"),
			Metastore:     &supersetv1alpha1.MetastoreSpec{URIFrom: secretRef("db-secret", "uri")},
			Lifecycle:     &supersetv1alpha1.LifecycleSpec{Disabled: new(true)},
		},
	}
}

// structuredProdMetastore returns a structured metastore valid for prod/staging
// (host + database + username, password via Secret reference).
func structuredProdMetastore() *supersetv1alpha1.MetastoreSpec {
	return &supersetv1alpha1.MetastoreSpec{
		Connection: &supersetv1alpha1.ConnectionSpec{
			Host:         new("db.example.com"),
			Database:     new("superset"),
			Username:     new("admin"),
			PasswordFrom: secretRef("db-secret", "password"),
		},
	}
}

// validSeedSource returns a seed source valid under the nested SeedSourceSpec
// rules: connection must be set, hostFrom is required (inline host is
// forbidden), exactly one of database/databaseFrom, exactly one of
// username/usernameFrom, and exactly one of password/passwordFrom.
func validSeedSource() supersetv1alpha1.SeedSourceSpec {
	return supersetv1alpha1.SeedSourceSpec{
		Connection: &supersetv1alpha1.ConnectionSpec{
			HostFrom:     secretRef("source", "host"),
			Database:     new("superset"),
			Username:     new("reader"),
			PasswordFrom: secretRef("source", "password"),
		},
	}
}

// inlineSecretCase is one inline-secret field that CEL must reject outside
// Development.
type inlineSecretCase struct {
	field  string
	slug   string
	mutate func(*supersetv1alpha1.Superset)
	want   string
}

var inlineSecretCases = []inlineSecretCase{
	{"secretKey", "secretkey", func(s *supersetv1alpha1.Superset) {
		s.Spec.SecretKey = new("plain-text-key")
		s.Spec.SecretKeyFrom = nil
	}, "secretKey is only allowed when environment is Development"},
	{"previousSecretKey", "prevkey", func(s *supersetv1alpha1.Superset) {
		s.Spec.PreviousSecretKey = new("old-key")
	}, "previousSecretKey is only allowed when environment is Development"},
	{"metastore.uri", "db-uri", func(s *supersetv1alpha1.Superset) {
		s.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
			URI: new("postgresql+psycopg2://u:p@postgres:5432/superset"),
		}
	}, "metastore.uri is only allowed when environment is Development"},
	{"metastore.password", "db-pw", func(s *supersetv1alpha1.Superset) {
		s.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
			Connection: &supersetv1alpha1.ConnectionSpec{
				Host:     new("postgres"),
				Database: new("superset"),
				Username: new("superset"),
				Password: new("plain-text-password"),
			},
		}
	}, "metastore.password is only allowed when environment is Development"},
	{"valkey.password", "valkey-pw", func(s *supersetv1alpha1.Superset) {
		s.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
			Connection: &supersetv1alpha1.ConnectionSpec{
				Host:     new("valkey"),
				Password: new("plain-text-password"),
			},
		}
	}, "valkey.password is only allowed when environment is Development"},
	{"websocketServer.config", "ws-config", func(s *supersetv1alpha1.Superset) {
		// The image override satisfies the image-required rule, isolating the
		// rule under test.
		s.Spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
			Image:  &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
			Config: &apiextensionsv1.JSON{Raw: []byte(`{"port":8080,"jwtSecret":"plain"}`)},
		}
	}, "websocketServer.config is only allowed when environment is Development"},
	{"lifecycle.seed.source.connection.password", "seed-pw", func(s *supersetv1alpha1.Superset) {
		s.Spec.Metastore = structuredProdMetastore()
		source := validSeedSource()
		source.Connection.Password = new("plain-text-password")
		source.Connection.PasswordFrom = nil
		s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
			Seed: &supersetv1alpha1.SeedTaskSpec{Source: source},
		}
	}, "lifecycle.seed.source.connection.password is only allowed when environment is Development"},
	{"lifecycle.init.adminUser", "admin", func(s *supersetv1alpha1.Superset) {
		s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
			Init: &supersetv1alpha1.InitTaskSpec{AdminUser: &supersetv1alpha1.AdminUserSpec{}},
		}
	}, "lifecycle.init.adminUser is only allowed when environment is Development"},
	{"lifecycle.init.loadExamples", "examples", func(s *supersetv1alpha1.Superset) {
		s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
			Init: &supersetv1alpha1.InitTaskSpec{LoadExamples: new(true)},
		}
	}, "lifecycle.init.loadExamples is only allowed when environment is Development"},
}

// inlineSecretEntries expands inlineSecretCases across Production and Staging,
// and across an omitted environment (which defaults to Production).
func inlineSecretEntries() []TableEntry {
	environments := []string{"Production", "Staging", ""}
	entries := make([]TableEntry, 0, len(environments)*len(inlineSecretCases))
	for _, env := range environments {
		label, suffix := env, strings.ToLower(env)
		if env == "" {
			label, suffix = "omitted environment", "default"
		}
		for _, c := range inlineSecretCases {
			entries = append(entries, Entry(c.field+" with "+label, "inline-"+c.slug+"-"+suffix, env, c.mutate, c.want))
		}
	}
	return entries
}

func withFlowerGatewayPath(path string) func(*supersetv1alpha1.Superset) {
	return func(s *supersetv1alpha1.Superset) {
		s.Spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{
			Service: &supersetv1alpha1.ComponentServiceSpec{GatewayPath: new(path)},
		}
	}
}

func withMetastoreDriver(driver string) func(*supersetv1alpha1.Superset) {
	return func(s *supersetv1alpha1.Superset) {
		s.Spec.Metastore = structuredProdMetastore()
		s.Spec.Metastore.Driver = new(driver)
	}
}

var _ = Describe("CEL Validation", Ordered, func() {
	BeforeAll(func() {
		nsObj := &corev1.Namespace{Name: celValidationNS}
		err := k8sClient.Create(ctx, nsObj)
		if err != nil && !errors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})

	// --- Secret externalization (inline secrets rejected outside Development) ---
	//
	// This is the comprehensive matrix for the flagship "secrets must be
	// externalized in Staging/Production" guarantee. It lives at the integration
	// tier because CEL validation needs a real API server; e2e keeps a single
	// representative smoke case to confirm the rules ship in the installed CRD.

	DescribeTable("rejects inline secrets outside Development",
		func(name, env string, mutate func(*supersetv1alpha1.Superset), want string) {
			cr := validProdSuperset(name)
			if env == "" {
				cr.Spec.Environment = nil
			} else {
				cr.Spec.Environment = new(supersetv1alpha1.Environment(env))
			}
			mutate(cr)
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(want))
		},
		inlineSecretEntries(),
	)

	It("rejects secretKey together with secretKeyFrom", func() {
		cr := validDevSuperset("secretkey-both")
		cr.Spec.SecretKeyFrom = secretRef("app-secret", "secret-key")
		err := k8sClient.Create(ctx, cr)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exactly one of secretKey (dev only) or secretKeyFrom must be set"))
	})

	// --- Pattern-restricted fields (values reach a shell or rendered Python) ---

	DescribeTable("rejects values outside the allowed pattern",
		func(name string, mutate func(*supersetv1alpha1.Superset), field string) {
			cr := validDevSuperset(name)
			mutate(cr)
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(field))
			Expect(err.Error()).To(ContainSubstring("should match"))
		},
		Entry("celeryFlower.service.gatewayPath with a command separator", "pattern-gwpath-semicolon",
			withFlowerGatewayPath("/x;rm -rf /"), "spec.celeryFlower.service.gatewayPath"),
		Entry("celeryFlower.service.gatewayPath with command substitution", "pattern-gwpath-subst",
			withFlowerGatewayPath("/$(id)"), "spec.celeryFlower.service.gatewayPath"),
		Entry("celeryFlower.service.gatewayPath with a space", "pattern-gwpath-space",
			withFlowerGatewayPath("/a b"), "spec.celeryFlower.service.gatewayPath"),
		Entry("metastore.driver with a statement separator", "pattern-driver-semicolon",
			withMetastoreDriver("psycopg2;import os"), "spec.metastore.driver"),
		Entry("metastore.driver with a quote", "pattern-driver-quote",
			withMetastoreDriver("psycopg2'"), "spec.metastore.driver"),
		Entry("valkey.cache.keyPrefix with a brace", "pattern-cache-prefix-brace",
			func(s *supersetv1alpha1.Superset) {
				s.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
					Connection: &supersetv1alpha1.ConnectionSpec{Host: new("valkey")},
					Cache:      &supersetv1alpha1.ValkeyCacheSpec{KeyPrefix: new("superset_{x}")},
				}
			}, "spec.valkey.cache.keyPrefix"),
		Entry("valkey.resultsBackend.keyPrefix with a quote", "pattern-results-prefix-quote",
			func(s *supersetv1alpha1.Superset) {
				s.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
					Connection:     &supersetv1alpha1.ConnectionSpec{Host: new("valkey")},
					ResultsBackend: &supersetv1alpha1.ValkeyResultsBackendSpec{KeyPrefix: new("results'")},
				}
			}, "spec.valkey.resultsBackend.keyPrefix"),
	)

	DescribeTable("accepts values matching the allowed pattern",
		func(name string, mutate func(*supersetv1alpha1.Superset)) {
			cr := validDevSuperset(name)
			mutate(cr)
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		},
		Entry("celeryFlower.service.gatewayPath", "pattern-gwpath-ok", withFlowerGatewayPath("/flower/v1_a.b-c")),
		Entry("metastore.driver", "pattern-driver-ok", withMetastoreDriver("psycopg")),
		Entry("valkey.cache.keyPrefix", "pattern-cache-prefix-ok",
			func(s *supersetv1alpha1.Superset) {
				s.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
					Connection: &supersetv1alpha1.ConnectionSpec{Host: new("valkey")},
					Cache:      &supersetv1alpha1.ValkeyCacheSpec{KeyPrefix: new("superset_cache:v1.a-b")},
				}
			}),
		Entry("valkey.resultsBackend.keyPrefix", "pattern-results-prefix-ok",
			func(s *supersetv1alpha1.Superset) {
				s.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
					Connection:     &supersetv1alpha1.ConnectionSpec{Host: new("valkey")},
					ResultsBackend: &supersetv1alpha1.ValkeyResultsBackendSpec{KeyPrefix: new("superset_results:")},
				}
			}),
	)

	// --- Metastore field constraints ---

	Describe("Metastore", func() {
		It("accepts a fully Secret-backed createDatabase target", func() {
			cr := validProdSuperset("meta-secret-createdb")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					HostFrom:     secretRef("db", "host"),
					PortFrom:     secretRef("db", "port"),
					DatabaseFrom: secretRef("db", "dbname"),
					UsernameFrom: secretRef("db", "username"),
					PasswordFrom: secretRef("db", "password"),
				},
				CreateDatabase: new(true),
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		It("accepts mixed literal and Secret-backed structured fields", func() {
			cr := validProdSuperset("meta-mixed-connection")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					Host: new("db.example.com"), DatabaseFrom: secretRef("db", "dbname"),
					UsernameFrom: secretRef("db", "username"), PasswordFrom: secretRef("db", "password"),
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		DescribeTable("rejects a literal together with its Secret-backed counterpart",
			func(name string, mutate func(*supersetv1alpha1.MetastoreSpec)) {
				cr := validDevSuperset(name)
				cr.Spec.Metastore = structuredProdMetastore()
				mutate(cr.Spec.Metastore)
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
			},
			Entry("host", "meta-host-hostfrom", func(m *supersetv1alpha1.MetastoreSpec) { m.Connection.HostFrom = secretRef("db", "host") }),
			Entry("port", "meta-port-portfrom", func(m *supersetv1alpha1.MetastoreSpec) {
				m.Connection.Port = new(int32(5432))
				m.Connection.PortFrom = secretRef("db", "port")
			}),
			Entry("database", "meta-db-dbfrom", func(m *supersetv1alpha1.MetastoreSpec) { m.Connection.DatabaseFrom = secretRef("db", "dbname") }),
			Entry("username", "meta-user-userfrom", func(m *supersetv1alpha1.MetastoreSpec) { m.Connection.UsernameFrom = secretRef("db", "user") }),
		)

		It("rejects uri together with uriFrom", func() {
			cr := validDevSuperset("meta-uri-urifrom")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				URI:     new("postgresql+psycopg2://u:p@host/db"),
				URIFrom: secretRef("db", "uri"),
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})

		It("rejects metastore password together with passwordFrom", func() {
			cr := validDevSuperset("meta-pw-pwfrom")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					Host:         new("db.example.com"),
					Database:     new("superset"),
					Username:     new("admin"),
					Password:     new("secret"),
					PasswordFrom: secretRef("db", "password"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})

		It("rejects uriFrom together with structured fields", func() {
			cr := validDevSuperset("meta-urifrom-struct")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				URIFrom: secretRef("db", "uri"),
				Connection: &supersetv1alpha1.ConnectionSpec{
					Host: new("db.example.com"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})

		It("rejects structured fields without host", func() {
			cr := validDevSuperset("meta-no-host")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					Database: new("superset"),
					Username: new("admin"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("require host or hostFrom to be set"))
		})

		It("rejects host without database and username", func() {
			cr := validDevSuperset("meta-host-only")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					Host: new("db.example.com"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("requires database or databaseFrom and username or usernameFrom"))
		})

		It("rejects createDatabase without structured metastore", func() {
			cr := validDevSuperset("meta-createdb-uri")
			cr.Spec.Metastore = &supersetv1alpha1.MetastoreSpec{
				URI:            new("postgresql+psycopg2://u:p@host/db"),
				CreateDatabase: new(true),
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("createDatabase requires structured metastore"))
		})

		DescribeTable("rejects empty structured literals",
			func(name string, metastore *supersetv1alpha1.MetastoreSpec) {
				cr := validDevSuperset(name)
				cr.Spec.Metastore = metastore
				Expect(k8sClient.Create(ctx, cr)).NotTo(Succeed())
			},
			Entry("host", "meta-empty-host", &supersetv1alpha1.MetastoreSpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new(""), Database: new("superset"), Username: new("admin")}}),
			Entry("database", "meta-empty-db", &supersetv1alpha1.MetastoreSpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("db"), Database: new(""), Username: new("admin")}}),
			Entry("username", "meta-empty-user", &supersetv1alpha1.MetastoreSpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("db"), Database: new("superset"), Username: new("")}}),
		)
	})

	// --- Valkey ---

	Describe("Valkey", func() {
		It("accepts a fully Secret-backed connection", func() {
			cr := validProdSuperset("vk-secret-connection")
			cr.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					HostFrom:     secretRef("vk", "endpoint"),
					PortFrom:     secretRef("vk", "port"),
					UsernameFrom: secretRef("vk", "username"),
					PasswordFrom: secretRef("vk", "password"),
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		It("rejects an explicitly empty host", func() {
			cr := validDevSuperset("vk-empty-host")
			cr.Spec.Valkey = &supersetv1alpha1.ValkeySpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("placeholder")}}
			u := toUnstructuredSuperset(cr)
			Expect(unstructured.SetNestedField(u.Object, "", "spec", "valkey", "connection", "host")).To(Succeed())
			err := k8sClient.Create(ctx, u)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("at least 1 chars"))
		})

		DescribeTable("rejects a literal together with its Secret-backed counterpart",
			func(name string, valkey *supersetv1alpha1.ValkeySpec) {
				cr := validDevSuperset(name)
				cr.Spec.Valkey = valkey
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(Or(ContainSubstring("mutually exclusive"), ContainSubstring("exactly one")))
			},
			Entry("host", "vk-host-hostfrom", &supersetv1alpha1.ValkeySpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("valkey"), HostFrom: secretRef("vk", "endpoint")}}),
			Entry("port", "vk-port-portfrom", &supersetv1alpha1.ValkeySpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("valkey"), Port: new(int32(6379)), PortFrom: secretRef("vk", "port")}}),
			Entry("username", "vk-user-userfrom", &supersetv1alpha1.ValkeySpec{Connection: &supersetv1alpha1.ConnectionSpec{Host: new("valkey"), Username: new("user"), UsernameFrom: secretRef("vk", "username")}}),
		)

		It("rejects valkey password together with passwordFrom", func() {
			cr := validDevSuperset("vk-pw-pwfrom")
			cr.Spec.Valkey = &supersetv1alpha1.ValkeySpec{
				Connection: &supersetv1alpha1.ConnectionSpec{
					Host:         new("valkey"),
					Password:     new("secret"),
					PasswordFrom: secretRef("vk", "password"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})
	})

	// --- Gunicorn / Celery preset constraints ---

	Describe("Worker presets", func() {
		It("rejects gunicorn threads > 1 with a non-gthread worker class", func() {
			cr := validDevSuperset("gunicorn-threads")
			cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{
				Gunicorn: &supersetv1alpha1.GunicornSpec{
					Threads:     new(int32(4)),
					WorkerClass: new("sync"),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("workerClass=gthread"))
		})

		It("rejects celery maxTasksPerChild with a non-prefork pool", func() {
			cr := validDevSuperset("celery-maxtasks")
			cr.Spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
				Celery: &supersetv1alpha1.CeleryWorkerProcessSpec{
					Pool:             new("threads"),
					MaxTasksPerChild: new(int32(100)),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxTasksPerChild only applies to pool=prefork"))
		})

		It("rejects celery maxMemoryPerChild with a non-prefork pool", func() {
			cr := validDevSuperset("celery-maxmem")
			cr.Spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
				Celery: &supersetv1alpha1.CeleryWorkerProcessSpec{
					Pool:              new("gevent"),
					MaxMemoryPerChild: new(int32(500000)),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxMemoryPerChild only applies to pool=prefork"))
		})
	})

	// --- Autoscaling / PDB ---

	Describe("Scaling", func() {
		It("rejects autoscaling maxReplicas below minReplicas", func() {
			cr := validDevSuperset("hpa-min-max")
			cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{
				Autoscaling: &supersetv1alpha1.AutoscalingSpec{
					MinReplicas: new(int32(5)),
					MaxReplicas: 3,
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxReplicas must be >= minReplicas"))
		})

		It("rejects PDB with both minAvailable and maxUnavailable", func() {
			cr := validDevSuperset("pdb-both")
			cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{
				PodDisruptionBudget: &supersetv1alpha1.PDBSpec{
					MinAvailable:   new(intstr.FromInt32(1)),
					MaxUnavailable: new(intstr.FromInt32(1)),
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})

		DescribeTable("rejects replicas or autoscaling when the effective scalingMode is External",
			func(name, message string, mutate func(*supersetv1alpha1.SupersetSpec)) {
				cr := validDevSuperset(name)
				mutate(&cr.Spec)
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(message))
			},
			Entry("top-level replicas", "external-tl-replicas", "replicas and autoscaling cannot be set when scalingMode is External",
				func(s *supersetv1alpha1.SupersetSpec) {
					s.ScalingMode = new(supersetv1alpha1.ScalingModeExternal)
					s.Replicas = new(int32(2))
				}),
			Entry("top-level autoscaling", "external-tl-autoscaling", "replicas and autoscaling cannot be set when scalingMode is External",
				func(s *supersetv1alpha1.SupersetSpec) {
					s.ScalingMode = new(supersetv1alpha1.ScalingModeExternal)
					s.Autoscaling = &supersetv1alpha1.AutoscalingSpec{MaxReplicas: 4}
				}),
			Entry("component replicas", "external-replicas", "celeryWorker.replicas and celeryWorker.autoscaling cannot be set",
				func(s *supersetv1alpha1.SupersetSpec) {
					s.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
						ScalingMode: new(supersetv1alpha1.ScalingModeExternal),
						Replicas:    new(int32(2)),
					}
				}),
			Entry("component autoscaling", "external-autoscaling", "celeryWorker.replicas and celeryWorker.autoscaling cannot be set",
				func(s *supersetv1alpha1.SupersetSpec) {
					s.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
						ScalingMode: new(supersetv1alpha1.ScalingModeExternal),
						Autoscaling: &supersetv1alpha1.AutoscalingSpec{MaxReplicas: 4},
					}
				}),
			Entry("component replicas under an inherited External", "external-inherited-replicas", "set webServer.scalingMode: Operator",
				func(s *supersetv1alpha1.SupersetSpec) {
					s.ScalingMode = new(supersetv1alpha1.ScalingModeExternal)
					s.WebServer = &supersetv1alpha1.WebServerComponentSpec{Replicas: new(int32(3))}
				}),
		)

		It("accepts a component opting out of a top-level External", func() {
			cr := validDevSuperset("external-opt-out")
			cr.Spec.ScalingMode = new(supersetv1alpha1.ScalingModeExternal)
			cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{
				ScalingMode: new(supersetv1alpha1.ScalingModeOperator),
				Replicas:    new(int32(3)),
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		It("accepts scalingMode External alongside top-level autoscaling", func() {
			cr := validDevSuperset("external-top-level-hpa")
			cr.Spec.Autoscaling = &supersetv1alpha1.AutoscalingSpec{MaxReplicas: 5}
			cr.Spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
				ScalingMode: new(supersetv1alpha1.ScalingModeExternal),
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})
	})

	// --- Ports ---

	Describe("Ports", func() {
		// Note: metastore/valkey connection ports (ConnectionSpec.Port) carry no
		// 1-65535 range validation in the current API — the operator defaults
		// them per database type — so they are not exercised here.
		DescribeTable("rejects ports outside 1-65535",
			func(name string, mutate func(*supersetv1alpha1.Superset), want string) {
				cr := validDevSuperset(name)
				mutate(cr)
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(want))
			},
			Entry("webServer.service.port zero", "port-service-zero", func(cr *supersetv1alpha1.Superset) {
				cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{Service: &supersetv1alpha1.ComponentServiceSpec{Port: new(int32(0))}}
			}, "spec.webServer.service.port in body should be greater than or equal to 1"),
		)
	})

	// --- Networking / Monitoring component requirements ---

	Describe("Networking", func() {
		It("rejects gateway and ingress set together", func() {
			cr := validDevSuperset("net-gw-ing")
			cr.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{}
			cr.Spec.Networking = &supersetv1alpha1.NetworkingSpec{
				Gateway: &supersetv1alpha1.GatewaySpec{
					GatewayRef: gatewayv1.ParentReference{Name: "gw"},
				},
				Ingress: &supersetv1alpha1.IngressSpec{Host: "superset.example.com"},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("gateway and ingress are mutually exclusive"))
		})

		It("rejects ingress without a web server", func() {
			cr := validDevSuperset("net-ing-nows")
			cr.Spec.Networking = &supersetv1alpha1.NetworkingSpec{
				Ingress: &supersetv1alpha1.IngressSpec{Host: "superset.example.com"},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.networking.ingress requires spec.webServer"))
		})

		It("rejects gateway without any routable component", func() {
			cr := validDevSuperset("net-gw-nocomp")
			cr.Spec.Networking = &supersetv1alpha1.NetworkingSpec{
				Gateway: &supersetv1alpha1.GatewaySpec{
					GatewayRef: gatewayv1.ParentReference{Name: "gw"},
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("routable service"))
		})

		It("rejects serviceMonitor without a web server", func() {
			cr := validDevSuperset("mon-noweb")
			cr.Spec.Monitoring = &supersetv1alpha1.MonitoringSpec{
				ServiceMonitor: &supersetv1alpha1.ServiceMonitorSpec{},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.monitoring.serviceMonitor requires spec.webServer"))
		})
	})

	// --- Lifecycle seed constraints ---

	Describe("Seed", func() {
		It("accepts a fully Secret-backed source connection", func() {
			cr := validProdSuperset("seed-secret-source")
			staging := supersetv1alpha1.EnvironmentStaging
			cr.Spec.Environment = &staging
			cr.Spec.Metastore = structuredProdMetastore()
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
				Seed: &supersetv1alpha1.SeedTaskSpec{Source: supersetv1alpha1.SeedSourceSpec{
					Connection: &supersetv1alpha1.ConnectionSpec{
						HostFrom: secretRef("source", "host"), PortFrom: secretRef("source", "port"),
						DatabaseFrom: secretRef("source", "dbname"), UsernameFrom: secretRef("source", "user"),
						PasswordFrom: secretRef("source", "password"),
					},
				}},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		It("rejects a source without hostFrom (the only way to set the host)", func() {
			cr := validDevSuperset("seed-no-hostfrom")
			cr.Spec.Metastore = structuredProdMetastore()
			source := validSeedSource()
			source.Connection.HostFrom = nil
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("hostFrom must be set"))
		})

		It("rejects a source with both host and hostFrom", func() {
			cr := validDevSuperset("seed-host-hostfrom")
			cr.Spec.Metastore = structuredProdMetastore()
			source := validSeedSource()
			source.Connection.Host = new("source-host")
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("host and hostFrom are mutually exclusive"))
		})

		It("rejects a source with an inline host and no hostFrom", func() {
			cr := validDevSuperset("seed-inline-host")
			cr.Spec.Metastore = structuredProdMetastore()
			source := validSeedSource()
			source.Connection.Host = new("source-host")
			source.Connection.HostFrom = nil
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("inline host is not allowed for the seed source; use hostFrom"))
		})

		It("rejects a source with both port and portFrom", func() {
			cr := validDevSuperset("seed-port-both")
			cr.Spec.Metastore = structuredProdMetastore()
			source := validSeedSource()
			source.Connection.Port = new(int32(5432))
			source.Connection.PortFrom = secretRef("source", "port")
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("port and portFrom are mutually exclusive"))
		})

		DescribeTable("rejects a source missing one side of a required pair",
			func(name, want string, mutate func(*supersetv1alpha1.SeedSourceSpec)) {
				cr := validDevSuperset(name)
				cr.Spec.Metastore = structuredProdMetastore()
				source := validSeedSource()
				mutate(&source)
				cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(want))
			},
			Entry("both database and databaseFrom", "seed-db-both",
				"exactly one of database or databaseFrom must be set",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.DatabaseFrom = secretRef("source", "dbname") }),
			Entry("neither database nor databaseFrom", "seed-db-neither",
				"exactly one of database or databaseFrom must be set",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.Database = nil }),
			Entry("both username and usernameFrom", "seed-user-both",
				"exactly one of username or usernameFrom must be set",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.UsernameFrom = secretRef("source", "user") }),
			Entry("neither username nor usernameFrom", "seed-user-neither",
				"exactly one of username or usernameFrom must be set",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.Username = nil }),
			Entry("both password and passwordFrom", "seed-pw-both",
				"password and passwordFrom are mutually exclusive",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.Password = new("plain") }),
			Entry("neither password nor passwordFrom", "seed-pw-neither",
				"one of password or passwordFrom must be set",
				func(s *supersetv1alpha1.SeedSourceSpec) { s.Connection.PasswordFrom = nil }),
		)

		DescribeTable("rejects empty source literals",
			func(name, field string) {
				cr := validDevSuperset(name)
				cr.Spec.Metastore = structuredProdMetastore()
				cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
					Seed: &supersetv1alpha1.SeedTaskSpec{Source: validSeedSource()},
				}
				u := toUnstructuredSuperset(cr)
				Expect(unstructured.SetNestedField(u.Object, "", "spec", "lifecycle", "seed", "source", "connection", field)).To(Succeed())
				err := k8sClient.Create(ctx, u)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("at least 1 chars"))
			},
			Entry("database", "seed-empty-db", "database"),
			Entry("username", "seed-empty-user", "username"),
		)

		It("rejects seed in Production mode", func() {
			cr := validProdSuperset("seed-prod")
			cr.Spec.Metastore = structuredProdMetastore()
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
				Seed: &supersetv1alpha1.SeedTaskSpec{Source: validSeedSource()},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("Development or Staging"))
		})

		It("rejects inline seed source password outside Development", func() {
			staging := supersetv1alpha1.EnvironmentStaging
			cr := validProdSuperset("seed-staging-pw")
			cr.Spec.Environment = &staging
			cr.Spec.Metastore = structuredProdMetastore()
			source := validSeedSource()
			source.Connection.Password = new("plain")
			source.Connection.PasswordFrom = nil
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{Source: source}}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("lifecycle.seed.source.connection.password is only allowed when environment is Development"))
			Expect(err.Error()).To(ContainSubstring("use lifecycle.seed.source.connection.passwordFrom in Staging"))
		})

		It("rejects seed without a structured metastore", func() {
			cr := validDevSuperset("seed-no-struct")
			// baseline metastore is a plain URI (not structured)
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
				Seed: &supersetv1alpha1.SeedTaskSpec{Source: validSeedSource()},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("requires structured metastore"))
		})
	})

	// --- Secret-key rotation constraints ---

	Describe("Rotation", func() {
		It("rejects previousSecretKey together with previousSecretKeyFrom", func() {
			cr := validDevSuperset("rotate-prevkey-both")
			cr.Spec.PreviousSecretKey = new("old-key")
			cr.Spec.PreviousSecretKeyFrom = secretRef("prev", "key")
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})

		It("rejects rotate task without a previous secret key", func() {
			cr := validDevSuperset("rotate-no-prevkey")
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
				Rotate: &supersetv1alpha1.RotateTaskSpec{},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("lifecycle.rotate requires previousSecretKey"))
		})
	})

	// --- Init task ---

	Describe("Init", func() {
		It("rejects init.command together with adminUser", func() {
			cr := validDevSuperset("init-cmd-admin")
			cr.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
				Init: &supersetv1alpha1.InitTaskSpec{
					Command:   []string{"superset", "init"},
					AdminUser: &supersetv1alpha1.AdminUserSpec{},
				},
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("init.command is mutually exclusive"))
		})
	})

	// --- ServiceAccount (operator-created names must derive from the CR name) ---

	Describe("ServiceAccount", func() {
		It("rejects create=true with a name different from metadata.name", func() {
			cr := validProdSuperset("sa-name-mismatch")
			cr.Spec.ServiceAccount = &supersetv1alpha1.ServiceAccountSpec{
				Create: new(true),
				Name:   "some-other-name",
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("serviceAccount.name must equal metadata.name"))
		})

		It("rejects unset create (defaults to true) with a mismatched name", func() {
			cr := validProdSuperset("sa-name-default-create")
			cr.Spec.ServiceAccount = &supersetv1alpha1.ServiceAccountSpec{
				Name: "some-other-name",
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("serviceAccount.name must equal metadata.name"))
		})

		It("allows create=true with a name equal to metadata.name", func() {
			cr := validProdSuperset("sa-name-match")
			cr.Spec.ServiceAccount = &supersetv1alpha1.ServiceAccountSpec{
				Create: new(true),
				Name:   "sa-name-match",
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		It("allows create=false with an arbitrary pre-existing name", func() {
			cr := validProdSuperset("sa-preexisting")
			cr.Spec.ServiceAccount = &supersetv1alpha1.ServiceAccountSpec{
				Create: new(false),
				Name:   "some-other-name",
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})
	})

	// --- Environment transitions (no in-place downgrade out of Production) ---

	Describe("Environment transitions", func() {
		It("rejects in-place downgrade from Production to Development", func() {
			cr := validProdSuperset("env-downgrade-dev")
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())

			// A live controller reconciles this CR and patches its status, bumping
			// the resourceVersion; retry the read-modify-update so it lands on a
			// current version and the CEL transition rule (not an optimistic-lock
			// conflict) is what rejects the change.
			Eventually(func(g Gomega) {
				fetched := &supersetv1alpha1.Superset{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cr), fetched)).To(Succeed())
				dev := supersetv1alpha1.EnvironmentDevelopment
				fetched.Spec.Environment = &dev
				err := k8sClient.Update(ctx, fetched)
				g.Expect(err).To(HaveOccurred())
				g.Expect(err.Error()).To(ContainSubstring("environment cannot be changed from Production"))
			}).Should(Succeed())
		})

		It("allows upgrade from Staging to Production", func() {
			cr := validProdSuperset("env-upgrade-prod")
			staging := supersetv1alpha1.EnvironmentStaging
			cr.Spec.Environment = &staging
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())

			// Retry read-modify-update around controller-driven status churn.
			Eventually(func(g Gomega) {
				fetched := &supersetv1alpha1.Superset{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cr), fetched)).To(Succeed())
				prod := supersetv1alpha1.EnvironmentProduction
				fetched.Spec.Environment = &prod
				g.Expect(k8sClient.Update(ctx, fetched)).To(Succeed())
			}).Should(Succeed())
		})
	})

	// --- Websocket server (experimental; config carries a JWT secret) ---

	Describe("Websocket", func() {
		// A valid image override is set so the image-required rule does not fire,
		// isolating the rule under test.
		wsImage := func() supersetv1alpha1.ComponentSpec {
			return supersetv1alpha1.ComponentSpec{
				Image: &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
			}
		}

		It("rejects websocketServer.config together with configFrom", func() {
			cr := validDevSuperset("ws-config-both")
			cr.Spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
				ComponentSpec: wsImage(),
				Config:        &apiextensionsv1.JSON{Raw: []byte(`{"port":8080}`)},
				ConfigFrom:    secretRef("ws-config", "config.json"),
			}
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mutually exclusive"))
		})
	})

	// --- Name length / DNS-label limits ---
	//
	// Rule 952 caps the name at 48 chars whenever lifecycle is enabled, which
	// would shadow the looser per-task limits (e.g. rotate's 49). The baseline
	// has lifecycle.disabled=true (exempting 952), so each entry that needs a
	// length above 48 keeps lifecycle disabled to isolate its own rule.

	Describe("Name length", func() {
		It("rejects a name longer than 63 characters", func() {
			cr := validDevSuperset(strings.Repeat("a", 64))
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("at most 63 characters"))
		})

		It("rejects a name that is not a valid DNS label", func() {
			cr := validDevSuperset("Invalid_Name")
			err := k8sClient.Create(ctx, cr)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("valid DNS label"))
		})

		DescribeTable("rejects names exceeding the component-specific limit",
			func(name string, mutate func(*supersetv1alpha1.Superset), want string) {
				cr := validDevSuperset(name)
				mutate(cr)
				err := k8sClient.Create(ctx, cr)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(want))
			},
			Entry("webServer (52)", strings.Repeat("a", 53),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.WebServer = &supersetv1alpha1.WebServerComponentSpec{}
				}, "at most 52 characters when webServer is enabled"),
			Entry("celeryWorker (49)", strings.Repeat("a", 50),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{}
				}, "at most 49 characters when celeryWorker is enabled"),
			Entry("celeryBeat (51)", strings.Repeat("a", 52),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.CeleryBeat = &supersetv1alpha1.CeleryBeatComponentSpec{}
				}, "at most 51 characters when celeryBeat is enabled"),
			Entry("celeryFlower (49)", strings.Repeat("a", 50),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{}
				}, "at most 49 characters when celeryFlower is enabled"),
			Entry("websocketServer (46)", strings.Repeat("a", 47),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
						Image: &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/ws")},
					}
				}, "at most 46 characters when websocketServer is enabled"),
			Entry("mcpServer (52)", strings.Repeat("a", 53),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.McpServer = &supersetv1alpha1.McpServerComponentSpec{}
				}, "at most 52 characters when mcpServer is enabled"),
			Entry("maintenancePage (46)", strings.Repeat("a", 47),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
						Disabled:        new(true),
						MaintenancePage: &supersetv1alpha1.MaintenancePageSpec{},
					}
				}, "at most 46 characters when lifecycle.maintenancePage is enabled"),
			Entry("rotate (49)", strings.Repeat("a", 50),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.PreviousSecretKey = new("old-key")
					s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{
						Disabled: new(true),
						Rotate:   &supersetv1alpha1.RotateTaskSpec{},
					}
				}, "at most 49 characters when lifecycle.rotate is enabled"),
			Entry("lifecycle enabled (48)", strings.Repeat("a", 49),
				func(s *supersetv1alpha1.Superset) {
					s.Spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{}
				}, "at most 48 characters when lifecycle is enabled"),
		)
	})
})
