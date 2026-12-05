package infra

import (
	"os"
	"strings"
)

const (
	ProfileLocal = "LOCAL"
	ProfileTest  = "TEST"
	ProfileUat   = "UAT"
)

type Config struct {
	AwsEndpoint        string
	AwsDefaultRegion   string
	ActiveProfile      string
	KafkaBrokers       []string
	EnableTestProducer bool
}

func NewConfig() Config {
	envMap := make(map[string]string)
	for _, env := range os.Environ() {
		kv := strings.SplitN(env, "=", 2)
		if len(kv) != 2 {
			continue
		}
		envMap[kv[0]] = kv[1]
	}

	activeProfile := envMap["ACTIVE_PROFILE"]
	if activeProfile == "" {
		activeProfile = ProfileLocal
	}
	activeProfile = strings.ToUpper(activeProfile)

	return Config{
		AwsEndpoint:        envMap["AWS_ENDPOINT"],
		AwsDefaultRegion:   envMap["AWS_DEFAULT_REGION"],
		KafkaBrokers:       strings.Split(envMap["KAFKA_BROKERS"], ","),
		ActiveProfile:      activeProfile,
		EnableTestProducer: strings.ToUpper(envMap["ENABLE_TEST_PRODUCER"]) == "TRUE",
	}
}
