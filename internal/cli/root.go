package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"copy-panel-tools/go-version/internal/runtime"
	"copy-panel-tools/go-version/internal/service"
	"github.com/spf13/cobra"
)

func NewRootCmd() *cobra.Command {
	var configPath string

	rootCmd := &cobra.Command{
		Use:          "copy-panel-tools",
		Short:        "Migrate DataEase resources across orgs",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCopy(configPath)
		},
	}

	rootCmd.PersistentFlags().StringVarP(&configPath, "config", "c", "config.yml", "Path to config.yml")
	rootCmd.AddCommand(newCopyCmd(&configPath))
	rootCmd.AddCommand(newCheckTreeCmd(&configPath))
	return rootCmd
}

func newCopyCmd(configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:          "copy",
		Short:        "Run the migration task",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCopy(*configPath)
		},
	}
}

func newCheckTreeCmd(configPath *string) *cobra.Command {
	var orgName string
	var resourceTypes []string

	cmd := &cobra.Command{
		Use:          "check-tree",
		Short:        "Inspect resource trees in a target org",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCheckTree(cmd.OutOrStdout(), *configPath, orgName, resourceTypes)
		},
	}

	cmd.Flags().StringVar(&orgName, "org", "测试组织", "Target org name")
	cmd.Flags().StringSliceVar(&resourceTypes, "types", []string{"datasource", "dataset", "dataV", "dashboard"}, "Resource types to inspect")
	return cmd
}

func runCopy(configPath string) error {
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

	if err := validateCopyDeps(svc); err != nil {
		return err
	}

	return svc.StartCopy(context.Background())
}

func runCheckTree(w io.Writer, configPath, orgName string, resourceTypes []string) error {
	cfg, err := runtime.LoadRuntimeConfig(configPath)
	if err != nil {
		return err
	}

	apiClient, err := runtime.NewDataEaseClient(cfg.BaseURL, cfg.AccessKey, cfg.SecretKey)
	if err != nil {
		return err
	}

	dept := runtime.NewDeptAdapter(apiClient)
	user := runtime.NewUserAdapter(apiClient)
	resource := runtime.NewResourceAdapter(apiClient)

	orgs, err := dept.ListOrgTree(service.OrgTreeRequest{Desc: true, Keyword: nil})
	if err != nil {
		return err
	}

	target := findOrgByName(orgs, orgName)
	if target == nil {
		return fmt.Errorf("target org not found: %s", orgName)
	}

	if err := user.SwitchOrg(target.ID); err != nil {
		return err
	}

	resourceTypes = normalizeCheckTreeTypes(resourceTypes)

	for _, resourceType := range resourceTypes {
		fmt.Fprintf(w, "== %s ==\n", resourceType)
		tree, err := resource.Tree(service.GetResourceTreeRequestV2{BusiFlag: resourceType})
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "nodes=%d\n", len(tree))
		flatten(w, tree, "0")
	}

	return nil
}

func validateCopyDeps(svc *service.CopyV2ResourceService) error {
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

func flatten(w io.Writer, nodes []*service.ResourceTreeModelV2, parent string) {
	for _, n := range nodes {
		fmt.Fprintf(w, "id=%s parent=%s leaf=%v name=%s children=%d\n", n.ID, parent, n.Leaf, n.Name, len(n.Children))
		if len(n.Children) > 0 {
			flatten(w, n.Children, n.ID)
		}
	}
}

func findOrgByName(nodes []*service.OrgTreeModel, name string) *service.OrgTreeModel {
	for _, n := range nodes {
		if n.Name == name {
			return n
		}
	}
	return nil
}

func normalizeCheckTreeTypes(resourceTypes []string) []string {
	if len(resourceTypes) == 0 {
		resourceTypes = []string{"datasource", "dataset", "dataV", "dashboard"}
	}

	seen := map[string]struct{}{}
	var normalized []string
	for _, resourceType := range resourceTypes {
		resourceType = strings.TrimSpace(resourceType)
		switch strings.ToLower(resourceType) {
		case "":
			continue
		case "panel":
			resourceType = "dashboard"
		case "datav":
			resourceType = "dataV"
		case "dashboard", "dataset", "datasource":
		default:
			resourceType = strings.TrimSpace(resourceType)
		}

		if _, ok := seen[resourceType]; ok {
			continue
		}
		seen[resourceType] = struct{}{}
		normalized = append(normalized, resourceType)
	}
	return normalized
}
