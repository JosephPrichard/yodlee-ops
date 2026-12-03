package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"yodleeops/cmd"
	"yodleeops/infra"

	svc "yodleeops/services"

	_ "net/http/pprof"

	"github.com/joho/godotenv"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		slog.Warn("starting: failed to load .env file", "err", err)
	}

	svc.InitLoggers(nil)

	serverConfig := infra.NewConfig()

	slog.Info("starting: starting server", "serverConfig", serverConfig)

	saramaConfig := infra.NewKafkaConfig(serverConfig)
	infra.CreateKafkaTopics(serverConfig, saramaConfig)

	state := svc.NewState(serverConfig, saramaConfig)
	defer state.Close()

	slog.Info("starting: starting consumer",
		"serverConfig", serverConfig, "saramaConfig", fmt.Sprintf("%+v", saramaConfig), "state", state)

	svc.StartConsumers(context.Background(), serverConfig.KafkaBrokers, saramaConfig, state.KafkaConfig, state)

	// produces messages to topics to easily test that producer/consumers are working without an external producer. comment out in prod.
	go cmd.ExecuteDemoProducer(serverConfig, saramaConfig)

	go func() {
		if err := http.ListenAndServe(":6060", nil); err != nil {
			log.Fatalf("starting: failed to start pprof server: %v", err)
		}
	}()

	mux := svc.MakeServeMux(state)
	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatalf("starting: failed to start server: %v", err)
	}
}
