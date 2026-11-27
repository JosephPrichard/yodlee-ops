package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"yodleeops/infra"

	svc "yodleeops/services"

	_ "net/http/pprof"

	"github.com/joho/godotenv"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		slog.Warn("starting yodlee ops: failed to load .env file", "err", err)
	}

	svc.InitLoggers(nil)

	serverConfig := infra.NewConfig()

	slog.Info("starting yodlee ops: starting server", "serverConfig", serverConfig)

	kafkaConfig := infra.NewKafkaConfig(serverConfig)
	infra.CreateKafkaTopics(serverConfig, kafkaConfig)

	state := svc.NewState(serverConfig, kafkaConfig)
	defer state.Close()

	slog.Info("starting yodlee ops: starting consumer", "serverConfig", serverConfig, "kafkaConfig", fmt.Sprintf("%+v", kafkaConfig))

	svc.StartConsumers(context.Background(), serverConfig.KafkaBrokers, kafkaConfig, nil, state)

	// produces messages to topics to easily test that producer/consumers are working without an external producer. comment out in prod.
	//go cmd.ExecuteDemoProducer(serverConfig, kafkaConfig)

	go func() {
		if err := http.ListenAndServe(":6060", nil); err != nil {
			log.Fatalf("starting yodlee ops: failed to start pprof server: %v", err)
		}
	}()

	mux := svc.MakeServeMux(state)
	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatalf("starting yodlee ops: failed to start server: %v", err)
	}
}
