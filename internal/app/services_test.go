package app

import (
	"testing"

	"qingbook/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestServiceRegistration(t *testing.T) {
	for target, service := range rpc.Services() {
		t.Run(target, func(t *testing.T) {
			runtime := new(Runtime)
			runtime.initServices()
			server := grpc.NewServer()
			t.Cleanup(server.Stop)
			if err := runtime.registerService(target, server); err != nil {
				t.Fatal(err)
			}
			if runtime.Assistant != nil {
				t.Cleanup(runtime.Assistant.Close)
			}
			handlers := server.GetServiceInfo()
			handler, ok := handlers[string(service.FullName())]
			if !ok || len(handlers) != 1 || len(handler.Methods) != service.Methods().Len() {
				t.Fatalf("server for %s disagrees with %s", target, service.FullName())
			}
			for _, method := range handler.Methods {
				if service.Methods().ByName(protoreflect.Name(method.Name)) == nil {
					t.Errorf("unknown handler %s/%s", service.FullName(), method.Name)
				}
			}
		})
	}
}
