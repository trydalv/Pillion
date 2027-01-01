package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	engine   = "github.com/trydalv/kafka-tcp-sidecar/engine"
	contract = "github.com/trydalv/kafka-tcp-sidecar/contract"
)

type module struct {
	Path, Version string
	Main          bool
	Replace       *module
}
type pkg struct {
	ImportPath    string
	Standard      bool
	Imports, Deps []string
	Module        *module
}

func listPackages(dir, arch string) ([]pkg, error) {
	cmd := exec.Command("go", "list", "-mod=readonly", "-deps", "-json=ImportPath,Standard,Module,Imports,Deps", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list %s for %s: %w", dir, arch, err)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	var graph []pkg
	for d.More() {
		var v pkg
		if err := d.Decode(&v); err != nil {
			return nil, err
		}
		graph = append(graph, v)
	}
	return graph, nil
}

// checkBuilds reads the packages for both processors of the image. They have to use the
// same modules, so that one inventory is enough.
func (p policy) checkBuilds(scope, dir string) ([]string, error) {
	var first []string
	for _, arch := range []string{"amd64", "arm64"} {
		graph, err := listPackages(dir, arch)
		if err != nil {
			return nil, err
		}
		entries, err := p.checkGo(scope, graph)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", arch, err)
		}
		slices.Sort(entries)
		if first == nil {
			first = entries
		} else if !slices.Equal(first, entries) {
			return nil, fmt.Errorf("%s: the builds for amd64 and arm64 use different modules", scope)
		}
	}
	return first, nil
}

func (p policy) checkGo(scope string, graph []pkg) ([]string, error) {
	root := map[string]string{"engine": engine, "contract": contract}[scope]
	packages := map[string]pkg{}
	external := map[string]string{}
	direct := map[string]bool{}
	var own []pkg
	for _, v := range graph {
		packages[v.ImportPath] = v
		if v.Standard {
			continue
		}
		m := v.Module
		if m == nil {
			return nil, fmt.Errorf("unresolved module for %s", v.ImportPath)
		}
		if m.Main {
			if m.Path != root {
				return nil, fmt.Errorf("unexpected main module %s", m.Path)
			}
			own = append(own, v)
			continue
		}
		if m.Replace != nil {
			if scope == "engine" && m.Path == contract && m.Replace.Version == "" && filepath.ToSlash(m.Replace.Path) == "../contract/go" {
				continue
			}
			return nil, fmt.Errorf("%s: unexpected replacement for %s", scope, m.Path)
		}
		if m.Path == contract {
			return nil, fmt.Errorf("expected local contract replacement")
		}
		external[m.Path] = m.Version
	}
	if len(own) == 0 {
		return nil, fmt.Errorf("no packages in %s", scope)
	}
	for _, v := range own {
		// Protect the scheduler even if a local wrapper hides the external import.
		if v.ImportPath == engine+"/internal/delivery" || strings.HasPrefix(v.ImportPath, engine+"/internal/delivery/") {
			for _, dep := range v.Deps {
				target, ok := packages[dep]
				if !ok || (!target.Standard && target.Module.Path != engine && target.Module.Path != contract) {
					return nil, fmt.Errorf("%s: scheduler depends on external package %s", v.ImportPath, dep)
				}
			}
		}
		for _, path := range v.Imports {
			target, ok := packages[path]
			if !ok {
				return nil, fmt.Errorf("missing import %s", path)
			}
			if target.Standard || target.Module.Main || target.Module.Path == contract {
				continue
			}
			m := target.Module
			if err := p.check(scope, m.Path, m.Version); err != nil {
				return nil, fmt.Errorf("%s imports %s: %w", v.ImportPath, path, err)
			}
			direct[m.Path] = true
		}
	}
	var report []string
	for name, version := range external {
		kind := "indirect"
		if direct[name] {
			kind = "direct"
		}
		report = append(report, fmt.Sprintf("%s %s %s %s", scope, kind, name, version))
	}
	return report, nil
}
