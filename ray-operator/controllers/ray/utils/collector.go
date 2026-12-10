package utils

import "strings"

// IsCollectorOptIn reports whether a namespace enables managed collector injection.
func IsCollectorOptIn(labels map[string]string) bool {
	if labels == nil {
		return false
	}
	value, ok := labels[CollectorOptInNamespaceLabelKey]
	return ok && strings.EqualFold(strings.TrimSpace(value), "true")
}

// IsCollectorOptOut reports whether the RayCluster opts out of managed collector injection.
func IsCollectorOptOut(labels map[string]string) bool {
	if labels == nil {
		return false
	}
	value, ok := labels[CollectorOptOutLabelKey]
	return ok && strings.EqualFold(strings.TrimSpace(value), "true")
}

// IsCollectorCredentialEnvName reports whether an env var is storage/credential configuration owned by RayHistoryServer.
func IsCollectorCredentialEnvName(name string) bool {
	switch name {
	case STORAGE_BACKEND, STORAGE_ROOT_DIR,
		GCS_BUCKET, S3_BUCKET, S3_ENDPOINT, S3_REGION,
		AZURE_STORAGE_CONTAINER, AZURE_STORAGE_CONNECTION_STRING,
		AZURE_STORAGE_ACCOUNT_URL, AZURE_STORAGE_AUTH_MODE,
		ALIYUN_BUCKET, ALIYUN_ENDPOINT, ALIYUN_REGION,
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
		"AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET",
		"GOOGLE_APPLICATION_CREDENTIALS", "S3DISABLE_SSL", "S3FORCE_PATH_STYLE",
		"SSL_CERT_FILE", "AWS_CA_BUNDLE":
		return true
	default:
		return strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "AZURE_")
	}
}
