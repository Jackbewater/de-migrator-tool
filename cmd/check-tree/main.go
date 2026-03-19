package main

import (
	"fmt"

	"copy-panel-tools/go-version/internal/runtime"
	"copy-panel-tools/go-version/internal/service"
)

func flatten(nodes []*service.ResourceTreeModelV2, parent string) {
	for _, n := range nodes {
		fmt.Printf("id=%s parent=%s leaf=%v name=%s children=%d\n", n.ID, parent, n.Leaf, n.Name, len(n.Children))
		if len(n.Children) > 0 {
			flatten(n.Children, n.ID)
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

func main() {
	cfg, err := runtime.LoadRuntimeConfig("./config.yml")
	if err != nil {
		panic(err)
	}

	api, err := runtime.NewDataEaseClient(cfg.BaseURL, cfg.AccessKey, cfg.SecretKey)
	if err != nil {
		panic(err)
	}

	dept := runtime.NewDeptAdapter(api)
	user := runtime.NewUserAdapter(api)
	resource := runtime.NewResourceAdapter(api)

	orgs, err := dept.ListOrgTree(service.OrgTreeRequest{Desc: true, Keyword: nil})
	if err != nil {
		panic(err)
	}

	target := findOrgByName(orgs, "测试组织")
	if target == nil {
		panic("target org not found")
	}

	if err := user.SwitchOrg(target.ID); err != nil {
		panic(err)
	}

	fmt.Println("== datasource ==")
	dsTree, err := resource.Tree(service.GetResourceTreeRequestV2{BusiFlag: "datasource"})
	if err != nil {
		panic(err)
	}
	fmt.Printf("nodes=%d\n", len(dsTree))
	flatten(dsTree, "0")

	fmt.Println("== dataset ==")
	dsetTree, err := resource.Tree(service.GetResourceTreeRequestV2{BusiFlag: "dataset"})
	if err != nil {
		panic(err)
	}
	fmt.Printf("nodes=%d\n", len(dsetTree))
	flatten(dsetTree, "0")
}
