package rpc

import (
	"io/fs"
	"os"
	"path"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Check source files as well as linked packages to catch unregistered services.
func TestProtocolOwners(t *testing.T) {
	services := Services()
	err := fs.WalkDir(os.DirFS(".."), ".", func(source string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || path.Ext(source) != ".proto" {
			return nil
		}
		dir := path.Dir(source)
		owner := path.Base(path.Dir(dir))
		if dir == "rpc/proto" {
			owner = "common"
		} else if dir != "services/"+owner+"/proto" {
			t.Errorf("protocol outside its service's proto directory: %s", source)
			return nil
		}
		file, err := protoregistry.GlobalFiles.FindFileByPath(source)
		if err != nil {
			t.Errorf("%s is missing from the compiled contracts, run make proto and check the catalog", source)
			return nil
		}
		namespace := "qingshu." + strings.ReplaceAll(owner, "-", "_")
		pkg := "qingbook/internal/" + dir + ";" + strings.ReplaceAll(owner, "-", "") + "pb"
		if string(file.Package()) != namespace || file.Options().(*descriptorpb.FileOptions).GetGoPackage() != pkg {
			t.Errorf("%s must declare package %s and go_package %q", source, namespace, pkg)
		}
		if entry.Name() != "service.proto" {
			if file.Services().Len() != 0 {
				t.Errorf("%s contains an RPC service outside service.proto", source)
			}
			return nil
		}
		if file.Services().Len() != 1 || services[owner] != file.Services().Get(0) {
			t.Errorf("expected exactly one service registered for %s", source)
		}
		delete(services, owner)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for target := range services {
		t.Errorf("missing service.proto for %s", target)
	}
}
