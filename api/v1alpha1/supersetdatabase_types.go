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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DatabaseConnectionSpec holds the structured connection settings for a
// database imported into Superset: host, port, database, username, and
// password, each with a Secret-backed *From counterpart. Plaintext
// password is rejected unconditionally (see SupersetDatabaseSpec rules).
// +kubebuilder:validation:XValidation:rule="!(has(self.host) && has(self.hostFrom))",message="host and hostFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.port) && has(self.portFrom))",message="port and portFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.database) && has(self.databaseFrom))",message="database and databaseFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.username) && has(self.usernameFrom))",message="username and usernameFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.password) && has(self.passwordFrom))",message="password and passwordFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!((has(self.database) || has(self.databaseFrom) || has(self.username) || has(self.usernameFrom) || has(self.password) || has(self.passwordFrom) || has(self.port) || has(self.portFrom)) && !(has(self.host) || has(self.hostFrom)))",message="structured fields require host or hostFrom to be set"
type DatabaseConnectionSpec struct {
	// The database hostname.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Host *string `json:"host,omitempty"`

	// Reference to a Secret key containing the database hostname.
	// Mutually exclusive with Host.
	// +optional
	HostFrom *corev1.SecretKeySelector `json:"hostFrom,omitempty"`

	// Database port, defaults per type
	// (5432 for PostgreSQL, 3306 for MySQL)
	// when Port and PortFrom are unset.
	// +optional
	Port *int32 `json:"port,omitempty"`

	// Reference to a Secret key containing the database port as a decimal string.
	// Mutually exclusive with Port.
	// +optional
	PortFrom *corev1.SecretKeySelector `json:"portFrom,omitempty"`

	// The database name to connect to.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Database *string `json:"database,omitempty"`

	// Reference to a Secret key containing the database name.
	// Mutually exclusive with Database.
	// +optional
	DatabaseFrom *corev1.SecretKeySelector `json:"databaseFrom,omitempty"`

	// The database username.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Username *string `json:"username,omitempty"`

	// Reference to a Secret key containing the database username.
	// Mutually exclusive with Username.
	// +optional
	UsernameFrom *corev1.SecretKeySelector `json:"usernameFrom,omitempty"`

	// The database password. In Staging or Production, CRD validation rejects plain
	// text passwords — use passwordFrom to reference a Kubernetes Secret.
	// +optional
	Password *string `json:"password,omitempty"`

	// Reference to a Secret key containing the database password.
	// Mutually exclusive with Password.
	// +optional
	PasswordFrom *corev1.SecretKeySelector `json:"passwordFrom,omitempty"`
}

// SupersetDatabaseSpec defines a database asset imported into Superset.
// +kubebuilder:validation:XValidation:rule="has(self.connection) != has(self.uriFrom)",message="exactly one of connection or uriFrom is required"
// +kubebuilder:validation:XValidation:rule="!has(self.uriFrom) || has(self.engine)",message="engine is required with uriFrom"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || has(self.engine)",message="engine is required with connection"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (has(self.connection.host) || has(self.connection.hostFrom))",message="structured connection requires host or hostFrom"
// +kubebuilder:validation:XValidation:rule="!has(self.uriFrom) || !has(self.connection)",message="uriFrom and connection are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || !has(self.connection.password)",message="plaintext database password is not allowed; use passwordFrom"
// +kubebuilder:validation:XValidation:rule="!has(self.uriFrom) || (self.uriFrom.name != \"\" && self.uriFrom.key != \"\")",message="uriFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (!has(self.connection.hostFrom) || (self.connection.hostFrom.name != \"\" && self.connection.hostFrom.key != \"\"))",message="hostFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (!has(self.connection.portFrom) || (self.connection.portFrom.name != \"\" && self.connection.portFrom.key != \"\"))",message="portFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (!has(self.connection.databaseFrom) || (self.connection.databaseFrom.name != \"\" && self.connection.databaseFrom.key != \"\"))",message="databaseFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (!has(self.connection.usernameFrom) || (self.connection.usernameFrom.name != \"\" && self.connection.usernameFrom.key != \"\"))",message="usernameFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.connection) || (!has(self.connection.passwordFrom) || (self.connection.passwordFrom.name != \"\" && self.connection.passwordFrom.key != \"\"))",message="passwordFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.sshTunnelFrom) || (self.sshTunnelFrom.name != \"\" && self.sshTunnelFrom.key != \"\")",message="sshTunnelFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.sshTunnelPasswordFrom) || (self.sshTunnelPasswordFrom.name != \"\" && self.sshTunnelPasswordFrom.key != \"\")",message="sshTunnelPasswordFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.sshTunnelPrivateKeyFrom) || (self.sshTunnelPrivateKeyFrom.name != \"\" && self.sshTunnelPrivateKeyFrom.key != \"\")",message="sshTunnelPrivateKeyFrom Secret name and key must be non-empty"
// +kubebuilder:validation:XValidation:rule="!has(self.sshTunnelPrivateKeyPasswordFrom) || (self.sshTunnelPrivateKeyPasswordFrom.name != \"\" && self.sshTunnelPrivateKeyPasswordFrom.key != \"\")",message="sshTunnelPrivateKeyPasswordFrom Secret name and key must be non-empty"
type SupersetDatabaseSpec struct {
	// SupersetRef identifies the Superset instance that receives this database.
	SupersetRef SupersetRef `json:"supersetRef"`
	// APIAuth contains Secret references for Superset REST API authentication.
	APIAuth SupersetAPIAuthSpec `json:"apiAuth"`
	// Name is the database display name in Superset.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Engine is the SQLAlchemy dialect (for example postgresql or mysql+pymysql).
	// Required when uriFrom supplies a full URI.
	// +optional
	Engine *string `json:"engine,omitempty"`
	// Connection supplies structured database connection settings.
	// Mutually exclusive with uriFrom.
	// +optional
	Connection *DatabaseConnectionSpec `json:"connection,omitempty"`
	// URIFrom references a Secret key containing the complete SQLAlchemy URI.
	// Plaintext URI values are intentionally unsupported.
	// +optional
	URIFrom *corev1.SecretKeySelector `json:"uriFrom,omitempty"`
	// EncryptedExtraFrom maps encrypted_extra fields to Secret keys.
	// Requires Superset 6.1.0 or later.
	// +optional
	EncryptedExtraFrom []SecretJSONPathSpec `json:"encryptedExtraFrom,omitempty"`
	// SSHTunnelFrom references the serialized SSH tunnel configuration.
	// +optional
	SSHTunnelFrom *corev1.SecretKeySelector `json:"sshTunnelFrom,omitempty"`
	// SSHTunnelPasswordFrom supplies the SSH tunnel password.
	// +optional
	SSHTunnelPasswordFrom *corev1.SecretKeySelector `json:"sshTunnelPasswordFrom,omitempty"`
	// SSHTunnelPrivateKeyFrom supplies the SSH private key.
	// +optional
	SSHTunnelPrivateKeyFrom *corev1.SecretKeySelector `json:"sshTunnelPrivateKeyFrom,omitempty"`
	// SSHTunnelPrivateKeyPasswordFrom supplies the private key password.
	// +optional
	SSHTunnelPrivateKeyPasswordFrom *corev1.SecretKeySelector `json:"sshTunnelPrivateKeyPasswordFrom,omitempty"`
	// AllowDml permits write statements from SQL Lab.
	// +optional
	AllowDml *bool `json:"allowDml,omitempty"`
	// FileUpload permits file uploads to this database.
	// +optional
	FileUpload *bool `json:"fileUpload,omitempty"`
	// ExposeInSqllab makes the database selectable in SQL Lab.
	// +optional
	ExposeInSqllab *bool `json:"exposeInSqlLab,omitempty"`
	// ImpersonateUser enables user impersonation where supported.
	// +optional
	ImpersonateUser *bool `json:"impersonateUser,omitempty"`
	// Trigger is an opaque value that forces a new import when changed. Set a
	// new value after rotating a referenced Secret to reapply the credentials.
	// +optional
	Trigger *string `json:"trigger,omitempty"`
	// DeletionPolicy is Retain: deleting this CR leaves the Superset asset intact.
	// +kubebuilder:default=Retain
	// +optional
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
}

// SupersetDatabaseStatus is the observed state of a database import.
type SupersetDatabaseStatus struct {
	// UUID is generated by the operator and remains stable across retries.
	// +optional
	UUID *string `json:"uuid,omitempty"`
	// ObservedGeneration is the latest spec generation processed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Checksum identifies the configuration currently being imported or last imported successfully.
	// +optional
	Checksum string `json:"checksum,omitempty"`
	// JobName is the stable import Job name currently being tracked.
	// +optional
	JobName string `json:"jobName,omitempty"`
	// JobUID prevents confusing a retry with an older Job of the same name.
	// +optional
	JobUID string `json:"jobUID,omitempty"`
	// RetryCount is the number of failed import attempts for the current spec.
	// +optional
	RetryCount int32 `json:"retryCount,omitempty"`
	// Conditions describe import availability and errors.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=="Available")].status`
// SupersetDatabase describes a database asset managed in a Superset instance.
type SupersetDatabase struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SupersetDatabaseSpec   `json:"spec,omitempty"`
	Status            SupersetDatabaseStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
// SupersetDatabaseList contains SupersetDatabase resources.
type SupersetDatabaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SupersetDatabase `json:"items"`
}
