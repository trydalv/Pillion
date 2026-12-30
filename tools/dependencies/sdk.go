package main

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"maps"
	"os"
	"strings"
)

type gradleModule struct {
	Component struct{ Group, Module, Version string }
	Variants  []struct {
		Name         string
		Dependencies []struct {
			Group, Module string
			Version       struct{ Requires string }
		}
	}
}
type pom struct {
	Group        string `xml:"groupId"`
	Name         string `xml:"artifactId"`
	Version      string `xml:"version"`
	Dependencies []struct {
		Group    string `xml:"groupId"`
		Artifact string `xml:"artifactId"`
		Version  string `xml:"version"`
		Scope    string `xml:"scope"`
	} `xml:"dependencies>dependency"`
}

func (p policy) checkSDK(path string) ([]string, error) {
	if !strings.HasSuffix(path, ".module") {
		return nil, fmt.Errorf("expected a .module file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	metadata, err := os.ReadFile(strings.TrimSuffix(path, ".module") + ".pom")
	if err != nil {
		return nil, err
	}
	return p.checkPublication(data, metadata)
}

type dependency struct{ Scope, Version string }

func (p policy) checkPublication(data, metadata []byte) ([]string, error) {
	var published gradleModule
	var maven pom
	if err := json.Unmarshal(data, &published); err != nil {
		return nil, err
	}
	if err := xml.Unmarshal(metadata, &maven); err != nil {
		return nil, err
	}
	id := published.Component
	if id.Group != "com.github.trydalv" || id.Module != "pillion-kotlin" || id.Version == "" ||
		maven.Group != id.Group || maven.Name != id.Module || maven.Version != id.Version {
		return nil, fmt.Errorf("unexpected or inconsistent SDK identity")
	}
	// Gradle includes the API dependencies again on the runtime variant.
	variants := map[string]map[string]string{}
	for _, v := range published.Variants {
		if v.Name != "apiElements" && v.Name != "runtimeElements" {
			if len(v.Dependencies) > 0 {
				return nil, fmt.Errorf("unreviewed SDK variant %s", v.Name)
			}
			continue
		}
		if variants[v.Name] != nil {
			return nil, fmt.Errorf("duplicate variant %s", v.Name)
		}
		deps := map[string]string{}
		for _, d := range v.Dependencies {
			name := d.Group + ":" + d.Module
			if _, ok := deps[name]; ok {
				return nil, fmt.Errorf("duplicate SDK dependency %s", name)
			}
			deps[name] = d.Version.Requires
		}
		variants[v.Name] = deps
	}
	api, runtime := variants["apiElements"], variants["runtimeElements"]
	if len(api) == 0 || len(runtime) == 0 {
		return nil, fmt.Errorf("missing SDK variants or dependencies")
	}
	for name, version := range api {
		if version == "" || runtime[name] != version {
			return nil, fmt.Errorf("inconsistent SDK variants for %s", name)
		}
	}
	gradle := map[string]dependency{}
	var report []string
	for name, version := range runtime {
		scope := "sdkRuntime"
		if _, ok := api[name]; ok {
			scope = "sdkApi"
		}
		if err := p.check(scope, name, version); err != nil {
			return nil, err
		}
		gradle[name] = dependency{scope, version}
		report = append(report, fmt.Sprintf("%s direct %s %s", scope, name, version))
	}
	pomDeps := map[string]dependency{}
	for _, d := range maven.Dependencies {
		name := d.Group + ":" + d.Artifact
		// The Kotlin multiplatform artifact publishes its JVM coordinate to Maven.
		if name == "org.jetbrains.kotlinx:kotlinx-coroutines-core-jvm" {
			name = "org.jetbrains.kotlinx:kotlinx-coroutines-core"
		}
		scope := map[string]string{"runtime": "sdkRuntime", "compile": "sdkApi", "": "sdkApi"}[d.Scope]
		if _, ok := pomDeps[name]; ok {
			return nil, fmt.Errorf("duplicate Maven dependency %s", name)
		}
		pomDeps[name] = dependency{scope, d.Version}
	}
	if !maps.Equal(gradle, pomDeps) {
		return nil, fmt.Errorf("Maven and Gradle dependency coordinates, versions or scopes differ")
	}
	return report, nil
}
