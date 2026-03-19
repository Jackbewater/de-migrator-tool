package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"copy-panel-tools/go-version/internal/runtime"
	"copy-panel-tools/go-version/internal/service"
	"github.com/spf13/cobra"
)

func main() {
	if err := newRootCmd().Execute(); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	var configPath string

	cmd := &cobra.Command{
		Use:   "copy-panel-tools",
		Short: "Copy DataEase V2 resources across orgs",
		RunE: func(cmd *cobra.Command, args []string) error {
			runtimeCfg, err := runtime.LoadRuntimeConfig(configPath)
			if err != nil {
				return err
			}

			apiClient, err := runtime.NewDataEaseClient(runtimeCfg.BaseURL, runtimeCfg.AccessKey, runtimeCfg.SecretKey)
			if err != nil {
				return err
			}
			dbExecutor, err := runtime.NewMySQLExecutor(runtimeCfg.DSN())
			if err != nil {
				return err
			}
			defer dbExecutor.Close()

			svc := &service.CopyV2ResourceService{
				DataSource: runtime.NewDataSourceAdapter(apiClient),
				User:       runtime.NewUserAdapter(apiClient),
				Panel:      runtime.NewPanelAdapter(apiClient),
				Dept:       runtime.NewDeptAdapter(apiClient),
				Resource:   runtime.NewResourceAdapter(apiClient),
				DataSet:    runtime.NewDataSetAdapter(apiClient),
				DB:         dbExecutor,
				Props: service.FixedPathPropertyReader{
					Path: configPath,
					Base: &service.YAMLPropertyReader{},
				},
			}

			if err := validateDeps(svc); err != nil {
				return err
			}

			return svc.StartCopy(context.Background())
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "config.yml", "Path to config.yml")
	return cmd
}

func validateDeps(svc *service.CopyV2ResourceService) error {
	var missing []string
	if svc.DataSource == nil {
		missing = append(missing, "DataSource")
	}
	if svc.User == nil {
		missing = append(missing, "User")
	}
	if svc.Panel == nil {
		missing = append(missing, "Panel")
	}
	if svc.Dept == nil {
		missing = append(missing, "Dept")
	}
	if svc.Resource == nil {
		missing = append(missing, "Resource")
	}
	if svc.DataSet == nil {
		missing = append(missing, "DataSet")
	}
	if svc.DB == nil {
		missing = append(missing, "DB")
	}
	if len(missing) > 0 {
		return errors.New("missing dependencies: " + strings.Join(missing, ", "))
	}
	return nil
}
