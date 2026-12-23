/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
*/

package controller

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"unicode"

	corev1 "k8s.io/api/core/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

type importInput struct {
	Kind     string
	Image    string
	Version  string
	URL      string
	Settings map[string]string
	Secrets  map[string]*corev1.SecretKeySelector
}

func resolveWebServerImage(parent *supersetv1alpha1.Superset) (string, string) {
	repo, tag := parent.Spec.Image.Repository, parent.Spec.Image.Tag
	if repo == "" {
		repo = "apachesuperset.docker.scarf.sh/apache/superset"
	}
	if parent.Spec.WebServer != nil && parent.Spec.WebServer.Image != nil {
		if parent.Spec.WebServer.Image.Repository != nil {
			repo = *parent.Spec.WebServer.Image.Repository
		}
		if parent.Spec.WebServer.Image.Tag != nil {
			tag = *parent.Spec.WebServer.Image.Tag
		}
	}
	if tag == "" {
		tag = "latest"
	}
	return repo + ":" + tag, tag
}

func buildDatabaseImportInput(database *supersetv1alpha1.SupersetDatabase, parent *supersetv1alpha1.Superset, endpoint string) (importInput, error) {
	if database == nil || parent == nil {
		return importInput{}, fmt.Errorf("database and parent are required")
	}
	if database.Spec.Name == "" {
		return importInput{}, fmt.Errorf("database name is required")
	}
	if database.Spec.Connection != nil && database.Spec.Connection.Password != nil {
		return importInput{}, fmt.Errorf("plaintext database password is not permitted")
	}
	if database.Spec.URIFrom == nil && database.Spec.Connection == nil {
		return importInput{}, fmt.Errorf("one of connection or uriFrom is required")
	}
	image, version := resolveWebServerImage(parent)
	if len(database.Spec.EncryptedExtraFrom) > 0 && !supersetVersionAtLeast(version, 6, 1) {
		return importInput{}, fmt.Errorf("encryptedExtraFrom requires Superset 6.1.0 or later; configured version is %q", version)
	}
	if endpoint == "" {
		service, port := webServerServiceRef(parent)
		endpoint = "http://" + net.JoinHostPort(service, strconv.Itoa(int(port)))
	}
	settings := map[string]string{"kind": "database", "name": database.Spec.Name, "engine": valueOrEmpty(database.Spec.Engine), "uuid": valueOrEmpty(database.Status.UUID), "endpoint": endpoint}
	secrets := map[string]*corev1.SecretKeySelector{
		"SUPERSET_USERNAME": database.Spec.APIAuth.UsernameFrom.DeepCopy(),
		"SUPERSET_PASSWORD": database.Spec.APIAuth.PasswordFrom.DeepCopy(),
	}
	addSelector(secrets, "DATABASE_URI", database.Spec.URIFrom)
	if c := database.Spec.Connection; c != nil {
		settings["host"] = valueOrEmpty(c.Host)
		settings["port"] = int32String(c.Port)
		settings["database"] = valueOrEmpty(c.Database)
		settings["username"] = valueOrEmpty(c.Username)
		addSelector(secrets, "DB_HOST", c.HostFrom)
		addSelector(secrets, "DB_PORT", c.PortFrom)
		addSelector(secrets, "DB_NAME", c.DatabaseFrom)
		addSelector(secrets, "DB_USERNAME", c.UsernameFrom)
		addSelector(secrets, "DB_PASSWORD", c.PasswordFrom)
	}
	if database.Spec.AllowDml != nil {
		settings["allow_dml"] = strconv.FormatBool(*database.Spec.AllowDml)
	}
	if database.Spec.FileUpload != nil {
		settings["allow_file_upload"] = strconv.FormatBool(*database.Spec.FileUpload)
	}
	if database.Spec.ExposeInSqllab != nil {
		settings["expose_in_sqllab"] = strconv.FormatBool(*database.Spec.ExposeInSqllab)
	}
	if database.Spec.ImpersonateUser != nil {
		settings["impersonate_user"] = strconv.FormatBool(*database.Spec.ImpersonateUser)
	}
	addSelector(secrets, "SSH_TUNNEL", database.Spec.SSHTunnelFrom)
	addSelector(secrets, "SSH_TUNNEL_PASSWORD", database.Spec.SSHTunnelPasswordFrom)
	addSelector(secrets, "SSH_TUNNEL_PRIVATE_KEY", database.Spec.SSHTunnelPrivateKeyFrom)
	addSelector(secrets, "SSH_TUNNEL_PRIVATE_KEY_PASSWORD", database.Spec.SSHTunnelPrivateKeyPasswordFrom)
	for i, extra := range database.Spec.EncryptedExtraFrom {
		key := fmt.Sprintf("ENCRYPTED_EXTRA_%d", i)
		settings[fmt.Sprintf("encrypted_extra_path_%d", i)] = extra.JSONPath
		secrets[key] = extra.ValueFrom.DeepCopy()
	}
	return importInput{Kind: "database", Image: image, Version: version, URL: endpoint, Settings: settings, Secrets: secrets}, nil
}

func supersetVersionAtLeast(version string, major, minor int) bool {
	version = strings.TrimPrefix(version, "v")
	parts := strings.SplitN(version, ".", 3)
	if len(parts) < 2 {
		return false
	}
	gotMajor, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	gotMinor, err := strconv.Atoi(strings.TrimRightFunc(parts[1], func(r rune) bool { return !unicode.IsDigit(r) }))
	if err != nil {
		return false
	}
	return gotMajor > major || (gotMajor == major && gotMinor >= minor)
}

func buildDatasetImportInput(dataset *supersetv1alpha1.SupersetDataset, database *supersetv1alpha1.SupersetDatabase, parent *supersetv1alpha1.Superset, endpoint string) (importInput, error) {
	if dataset == nil || database == nil || parent == nil {
		return importInput{}, fmt.Errorf("dataset, database, and parent are required")
	}
	if dataset.Spec.TableName == "" {
		return importInput{}, fmt.Errorf("tableName is required")
	}
	image, version := resolveWebServerImage(parent)
	if endpoint == "" {
		service, port := webServerServiceRef(parent)
		endpoint = "http://" + net.JoinHostPort(service, strconv.Itoa(int(port)))
	}
	settings := map[string]string{"kind": "dataset", "table_name": dataset.Spec.TableName, "database_uuid": valueOrEmpty(database.Status.UUID), "uuid": valueOrEmpty(dataset.Status.UUID), "endpoint": endpoint}
	if dataset.Spec.SQL != nil {
		settings["sql"] = *dataset.Spec.SQL
	}
	if dataset.Spec.Schema != nil {
		settings["schema"] = *dataset.Spec.Schema
	}
	if dataset.Spec.Catalog != nil {
		settings["catalog"] = *dataset.Spec.Catalog
	}
	if dataset.Spec.Extra != nil {
		settings["extra"] = *dataset.Spec.Extra
	}
	secrets := map[string]*corev1.SecretKeySelector{
		"SUPERSET_USERNAME": dataset.Spec.APIAuth.UsernameFrom.DeepCopy(),
		"SUPERSET_PASSWORD": dataset.Spec.APIAuth.PasswordFrom.DeepCopy(),
	}
	return importInput{Kind: "dataset", Image: image, Version: version, URL: endpoint, Settings: settings, Secrets: secrets}, nil
}

func addSelector(target map[string]*corev1.SecretKeySelector, name string, selector *corev1.SecretKeySelector) {
	if selector != nil {
		target[name] = selector.DeepCopy()
	}
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func int32String(value *int32) string {
	if value == nil {
		return ""
	}
	return strconv.FormatInt(int64(*value), 10)
}
