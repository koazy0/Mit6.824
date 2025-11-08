package common

import (
	"os"
	"path/filepath"
)

func ReadFileFromDir(path string) map[string]string {
	result := make(map[string]string)
	entities, err := os.ReadDir(path)
	if err != nil {
		return nil

	}
	for _, entity := range entities {
		if entity.IsDir() {
			continue
		}
		fileByte, err := os.ReadFile(filepath.Join(path, entity.Name()))
		if err != nil {
			return nil
		}
		result[entity.Name()] = string(fileByte)
	}
	return result
}
