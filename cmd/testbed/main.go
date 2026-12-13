package main

import (
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/demotools"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockagent"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockllm"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockoptimizer"
)

func main() {
	mode := os.Getenv("TESTBED_MODE")
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}

	var addr string
	var handler http.Handler
	switch mode {
	case "mock-llm":
		reg, err := model.LoadRegistryFromEnv()
		if err != nil {
			log.Fatal(err)
		}
		mock := mockllm.New(reg.Limits())
		mock.LogMessages = platform.EnvBool("MOCK_LOG_MESSAGES", false)
		addr = platform.Env("MOCK_ADDR", ":8080")
		handler = mock.Handler()
	case "mock-agent":
		addr = platform.Env("LISTEN_ADDR", ":8082")
		handler = (mockagent.Agent{
			Model:     model.Client{BaseURL: platform.Env("MODEL_BASE_URL", "http://localhost:18080/v1"), HTTP: platform.Client(0)},
			ToolBase:  platform.Env("TOOL_BASE_URL", "http://localhost:8083"),
			ProxyBase: platform.Env("REPLAY_PROXY_URL", "http://localhost:8084"),
		}).Handler()
	case "mock-optimizer":
		addr = platform.Env("LISTEN_ADDR", ":8091")
		handler = (&mockoptimizer.Optimizer{}).Handler()
	case "demo-tools":
		addr = platform.Env("LISTEN_ADDR", ":8083")
		handler = demotools.Handler()
	default:
		fmt.Fprintln(os.Stderr, "usage: testbed {mock-llm|demo-tools|mock-agent|mock-optimizer} or set TESTBED_MODE")
		os.Exit(2)
	}

	if err := platform.Serve(addr, handler); err != nil {
		log.Fatal(err)
	}
}
