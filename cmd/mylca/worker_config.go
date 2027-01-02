package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"text/template"
	"time"

	"github.com/dkh/mylca/internal/config"
)

func workerConfigPath(worker service, key, fallback string) (string, error) {
	file := worker.env[key]
	if file == "" {
		file = fallback
	}
	if !path.IsAbs(file) && worker.definition.Process != nil && worker.definition.Process.Cwd != nil {
		file = path.Join(*worker.definition.Process.Cwd, file)
	}
	if !path.IsAbs(file) || path.Clean(file) == "/" {
		return "", fmt.Errorf("cannot resolve Worker setting %s to an absolute path", key)
	}
	return path.Clean(file), nil
}

func readLocalConfig(file string) ([]byte, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit || len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("%s must contain between 1 byte and 1 MiB of configuration", file)
	}
	return data, nil
}

func (u *updater) updateWorkerConfig(ctx context.Context, router service) (err error) {
	var models []byte
	if u.o.models != "" {
		models, err = readLocalConfig(u.o.models)
		if err != nil {
			return err
		}
		catalog, err := config.ParseCatalog(bytes.NewReader(models))
		if err != nil {
			return fmt.Errorf("invalid replacement model catalog: %w", err)
		}
		cfg, err := config.LoadFromMap(router.env)
		if err != nil {
			return fmt.Errorf("invalid router settings: %w", err)
		}
		if _, ok := catalog.Models[cfg.DefaultModel]; !ok {
			return fmt.Errorf("replacement catalog must retain router default model %q", cfg.DefaultModel)
		}
	}
	type fileUpdate struct {
		path               string
		contents, original []byte
	}
	var prompts []fileUpdate
	if u.o.prompts != "" {
		for _, name := range config.PromptFilenames() {
			data, err := readLocalConfig(filepath.Join(u.o.prompts, name))
			if err != nil {
				return err
			}
			if _, err := template.New(name).Parse(string(data)); err != nil {
				return fmt.Errorf("invalid prompt %s: %w", name, err)
			}
			prompts = append(prompts, fileUpdate{path: name, contents: data})
		}
	}
	var changed []fileUpdate
	var target string
	defer func() {
		if err == nil || len(changed) == 0 {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		defer cancel()
		for i := len(changed) - 1; i >= 0; i-- {
			file := changed[i]
			err = errors.Join(err, u.fly.writeConfig(cleanup, target, file.path, file.original, true, "0644"))
		}
		err = errors.Join(err, u.fly.coldStop(cleanup, target))
	}()
	return u.updateTemplate(ctx, router, "Worker configuration update", func(ctx context.Context, sprite string, worker service) error {
		target = sprite
		var files []fileUpdate
		if models != nil {
			file, err := workerConfigPath(worker, "MYLCA_MODELS", "deploy/models.yaml")
			if err != nil {
				return err
			}
			files = append(files, fileUpdate{path: file, contents: models})
		}
		if len(prompts) != 0 {
			dir, err := workerConfigPath(worker, "MYLCA_PROMPTS", "deploy/prompts")
			if err != nil {
				return err
			}
			for _, prompt := range prompts {
				files = append(files, fileUpdate{path: path.Join(dir, prompt.path), contents: prompt.contents})
			}
		}
		for i := range files {
			old, err := u.fly.readConfig(ctx, sprite, files[i].path)
			if err != nil {
				return fmt.Errorf("back up Worker configuration: %w", err)
			}
			files[i].original = old
		}
		for _, file := range files {
			if bytes.Equal(file.contents, file.original) {
				continue
			}
			changed = append(changed, file)
			if err := u.fly.writeConfig(ctx, sprite, file.path, file.contents, true, "0644"); err != nil {
				return err
			}
		}
		return u.restartAndProbe(ctx, sprite, u.o.workerService, worker, true)
	})
}
