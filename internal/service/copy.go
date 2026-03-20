package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const publishedPanelStatus = 1

type CopyV2ResourceService struct {
	DataSource DataSourceService
	User       UserService
	Panel      PanelService
	Dept       DeptService
	Resource   ResourceService
	DataSet    DataSetService
	DB         DBExecutor
	Props      PropertyReader
	Logger     Logger
}

func (s *CopyV2ResourceService) StartCopy(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.Props == nil {
		s.Props = FilePropertyReader{}
	}
	logger := s.logger()

	moveInfoJSON, err := s.Props.Get("/opt/move_resource.properties", "move_info")
	if err != nil {
		return err
	}

	var moveInfos []MoveInfo
	if err := json.Unmarshal([]byte(moveInfoJSON), &moveInfos); err != nil {
		return fmt.Errorf("parse move_info: %w", err)
	}

	logger.Printf("copy: org count=%d", len(moveInfos))

	for _, moveInfo := range moveInfos {
		logger.Printf("copy: start org=%s", moveInfo)

		sourceOrgList := splitPath(moveInfo.SourceOrg)
		targetOrgList := splitPath(moveInfo.TargetOrg)

		orgTreeModelList, err := s.Dept.ListOrgTree(OrgTreeRequest{})
		if err != nil {
			return err
		}

		var sourceOrgModel *OrgTreeModel
		for i, sourceOrg := range sourceOrgList {
			if len(orgTreeModelList) == 0 {
				return fmt.Errorf("source org node not found: %s", sourceOrg)
			}
			found := findOrgByName(orgTreeModelList, sourceOrg)
			if found != nil && i < len(sourceOrgList)-1 {
				orgTreeModelList = found.Children
			} else if found != nil && i == len(sourceOrgList)-1 {
				sourceOrgModel = found
				logger.Printf("copy: source org found name=%s id=%s", sourceOrgModel.Name, sourceOrgModel.ID)
			} else {
				return fmt.Errorf("source org node not found: %s", sourceOrg)
			}
		}
		if sourceOrgModel == nil {
			return errors.New("source org not found")
		}
		sourceOrgID := sourceOrgModel.ID

		orgTreeModelList, err = s.Dept.ListOrgTree(OrgTreeRequest{})
		if err != nil {
			return err
		}

		pid := "0"
		createIndex := 0
		startCreate := false
		var targetOrgModel *OrgTreeModel

		for i, targetOrg := range targetOrgList {
			if len(orgTreeModelList) == 0 {
				createIndex = i
				startCreate = true
				if _, err := s.Dept.CreateOrg(CreateOrgRequest{Name: targetOrg, Pid: pid}); err != nil {
					return err
				}
				orgTreeModelList, err = s.Dept.ListOrgTree(OrgTreeRequest{})
				if err != nil {
					return err
				}
				newCreateOrg, err := findOrgByPath(orgTreeModelList, targetOrgList, createIndex)
				if err != nil {
					return err
				}
				pid = newCreateOrg.ID
				logger.Printf("copy: target org created name=%s id=%s", newCreateOrg.Name, newCreateOrg.ID)
				if i == len(targetOrgList)-1 {
					targetOrgModel = newCreateOrg
				}
			} else {
				found := findOrgByName(orgTreeModelList, targetOrg)
				if found != nil && i < len(targetOrgList)-1 && !startCreate {
					orgTreeModelList = found.Children
					pid = found.ID
					logger.Printf("copy: target org found name=%s id=%s", found.Name, found.ID)
				} else if found != nil && i == len(targetOrgList)-1 && !startCreate {
					targetOrgModel = found
					pid = targetOrgModel.ID
					logger.Printf("copy: target org found name=%s id=%s", targetOrgModel.Name, targetOrgModel.ID)
				} else {
					createIndex = i
					startCreate = true
					if _, err := s.Dept.CreateOrg(CreateOrgRequest{Name: targetOrg, Pid: pid}); err != nil {
						return err
					}
					orgTreeModelList, err = s.Dept.ListOrgTree(OrgTreeRequest{})
					if err != nil {
						return err
					}
					newCreateOrg, err := findOrgByPath(orgTreeModelList, targetOrgList, createIndex)
					if err != nil {
						return err
					}
					pid = newCreateOrg.ID
					logger.Printf("copy: target org created name=%s id=%s", newCreateOrg.Name, newCreateOrg.ID)
					if i == len(targetOrgList)-1 {
						targetOrgModel = newCreateOrg
					}
				}
			}
		}

		if targetOrgModel == nil {
			return errors.New("target org not found")
		}
		targetOrgID := targetOrgModel.ID

		if err := s.User.SwitchOrg(sourceOrgID); err != nil {
			return err
		}

		busiFlag, err := s.Props.Get("/opt/move_resource.properties", "busi_flag")
		if err != nil {
			return err
		}

		getTreeReq := GetResourceTreeRequestV2{BusiFlag: busiFlag}
		sourcePanelTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}
		getTreeReq.BusiFlag = "dataset"
		sourceDatasetTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}
		getTreeReq.BusiFlag = "datasource"
		sourceDatasourceTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}

		if err := s.User.SwitchOrg(targetOrgID); err != nil {
			return err
		}

		getTreeReq.BusiFlag = busiFlag
		targetPanelTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}
		if len(targetPanelTree) == 0 {
			targetPanelTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
		}
		getTreeReq.BusiFlag = "dataset"
		targetDatasetTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}
		if len(targetDatasetTree) == 0 {
			targetDatasetTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
		}
		getTreeReq.BusiFlag = "datasource"
		targetDatasourceTree, err := s.Resource.Tree(getTreeReq)
		if err != nil {
			return err
		}
		if len(targetDatasourceTree) == 0 {
			targetDatasourceTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
		}

		if err := s.User.SwitchOrg(sourceOrgID); err != nil {
			return err
		}

		if len(sourcePanelTree) == 0 {
			return errors.New("resource tree is empty")
		}

		moveResourceType, err := s.Props.Get("/opt/move_resource.properties", "move_resource_type")
		if err != nil {
			return err
		}
		resourceName, err := s.Props.Get("/opt/move_resource.properties", "resource_name")
		if err != nil {
			return err
		}

		logger.Printf("copy: prepare target org=%s type=%s resource=%s", moveInfo.TargetOrg, moveResourceType, resourceName)

		sourceResourceNames := splitPath(resourceName)

		var sourcePanels []*ResourceTreeModelV2
		var targetPanels []*ResourceTreeModelV2
		var sourceDatasets []*ResourceTreeModelV2
		var targetDatasets []*ResourceTreeModelV2
		var sourceDataSources []*ResourceTreeModelV2
		var targetDataSources []*ResourceTreeModelV2

		findResource(sourcePanelTree, &sourcePanels, "0")
		findResource(targetPanelTree, &targetPanels, "0")
		findResource(sourceDatasetTree, &sourceDatasets, "0")
		findResource(targetDatasetTree, &targetDatasets, "0")
		findResource(sourceDatasourceTree, &sourceDataSources, "0")
		findResource(targetDatasourceTree, &targetDataSources, "0")

		sourceResourceLevel := map[string]*ResourceTreeModelV2{}
		for i := range sourceResourceNames {
			name := sourceResourceNames[i]
			var found *ResourceTreeModelV2
			for _, resource := range sourcePanels {
				if i == 0 {
					if name == resource.Name {
						found = resource
						break
					}
				} else {
					prev := sourceResourceLevel[sourceResourceNames[i-1]]
					if name == resource.Name && prev != nil && prev.ID == resource.ParentID {
						found = resource
						break
					}
				}
			}
			if found != nil {
				sourceResourceLevel[name] = found
			} else {
				return fmt.Errorf("path not found: %s", name)
			}
		}

		linkMap := map[string]string{}
		idLinkMap := map[string]string{}

		datasourceIdMap := map[string]string{}
		datasetFieldIdMap := map[string]string{}
		datasetFieldNameMap := map[string]string{}
		datasetGroupIdMap := map[string]string{}
		datasetTableIdMap := map[string]string{}
		panelIdMap := map[string]string{}

		if moveResourceType == "resource" {
			logger.Printf("copy: resource type=%s count=1", busiFlag)
			last := sourceResourceLevel[sourceResourceNames[len(sourceResourceNames)-1]]
			logger.Printf("copy: start panel id=%s name=%s", last.ID, sourceResourceNames[len(sourceResourceNames)-1])

			if err := s.copyOnePanel(last.ID, busiFlag,
				sourcePanels, sourceDatasets, sourceDataSources,
				targetPanelTree, targetDatasetTree, targetDatasourceTree,
				sourceOrgID, targetOrgID, moveResourceType,
				nil, nil, datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
				moveInfo, panelIdMap); err != nil {
				return err
			}

			logger.Printf("copy: end panel id=%s name=%s", last.ID, sourceResourceNames[len(sourceResourceNames)-1])

			if err := s.refreshCache(targetOrgID, busiFlag); err != nil {
				return err
			}
		} else if moveResourceType == "folder" {
			resourceNode := sourceResourceLevel[sourceResourceNames[len(sourceResourceNames)-1]]
			if resourceNode == nil {
				return fmt.Errorf("folder not found: %s", sourceResourceNames[len(sourceResourceNames)-1])
			}
			if resourceNode.Leaf {
				return fmt.Errorf("move_resource_type=folder but resource is leaf: %s", resourceNode.Name)
			}
			var resourceNodeList []*ResourceTreeModelV2
			findResource(resourceNode.Children, &resourceNodeList, resourceNode.ID)

			var panelList []*ResourceTreeModelV2
			for _, node := range resourceNodeList {
				if node.Leaf {
					panelList = append(panelList, node)
				}
			}

			for _, panel := range panelList {
				linkDetails, err := s.Panel.GetLinkDetails(panel.ID)
				if err != nil {
					return err
				}
				if linkDetails != nil && linkDetails.UUID != "" {
					linkMap[linkDetails.UUID] = GenRandomNum()
					idLinkMap[panel.ID] = linkDetails.UUID
				}
			}

			if err := s.ensurePanelFolderTree(resourceNode, sourcePanels, targetPanels, targetOrgID, panelIdMap); err != nil {
				return err
			}

			logger.Printf("copy: folder panel count=%d", len(panelList))

			for _, r := range panelList {
				logger.Printf("copy: panel start name=%s id=%s", r.Name, r.ID)

				if err := s.User.SwitchOrg(targetOrgID); err != nil {
					return err
				}

				getTreeReq.BusiFlag = busiFlag
				targetPanelTree, err = s.Resource.Tree(getTreeReq)
				if err != nil {
					return err
				}
				if len(targetPanelTree) == 0 {
					targetPanelTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
				}
				getTreeReq.BusiFlag = "dataset"
				targetDatasetTree, err = s.Resource.Tree(getTreeReq)
				if err != nil {
					return err
				}
				if len(targetDatasetTree) == 0 {
					targetDatasetTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
				}
				getTreeReq.BusiFlag = "datasource"
				targetDatasourceTree, err = s.Resource.Tree(getTreeReq)
				if err != nil {
					return err
				}
				if len(targetDatasourceTree) == 0 {
					targetDatasourceTree = []*ResourceTreeModelV2{{Leaf: false, Children: []*ResourceTreeModelV2{}, ParentID: "0"}}
				}

				targetPanels = []*ResourceTreeModelV2{}
				targetDatasets = []*ResourceTreeModelV2{}
				targetDataSources = []*ResourceTreeModelV2{}

				findResource(targetPanelTree, &targetPanels, "0")
				findResource(targetDatasetTree, &targetDatasets, "0")
				findResource(targetDatasourceTree, &targetDataSources, "0")

				if err := s.copyOnePanel(r.ID, busiFlag,
					sourcePanels, sourceDatasets, sourceDataSources,
					targetPanelTree, targetDatasetTree, targetDatasourceTree,
					sourceOrgID, targetOrgID, moveResourceType,
					linkMap, idLinkMap, datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
					moveInfo, panelIdMap); err != nil {
					return err
				}

				logger.Printf("copy: panel end name=%s id=%s", r.Name, r.ID)
			}

			if err := s.refreshCache(targetOrgID, busiFlag); err != nil {
				return err
			}
		} else {
			return errors.New("unknown move_resource_type")
		}
	}

	return nil
}

func (s *CopyV2ResourceService) copyOnePanel(panelID, busiFlag string,
	sourcePanels, sourceDatasets, sourceDataSources []*ResourceTreeModelV2,
	targetPanelTree, targetDatasetTree, targetDatasourceTree []*ResourceTreeModelV2,
	sourceOrgID, targetOrgID, moveResourceType string,
	linkMap, idLinkMap map[string]string,
	datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap map[string]string,
	moveInfo MoveInfo, panelIdMap map[string]string) error {

	if err := s.User.SwitchOrg(sourceOrgID); err != nil {
		return err
	}

	panelDetail, err := s.Panel.GetPanelDetails(GetPanelDetailsRequestV2{ID: panelID, BusiFlag: busiFlag, Source: "main"})
	if err != nil {
		return err
	}
	if panelDetail == nil {
		return fmt.Errorf("panel not found: %s", panelID)
	}

	var sourceFieldsDTOList []SourceFieldsDTO
	for key, raw := range panelDetail.CanvasViewInfo {
		if !strings.Contains(panelDetail.ComponentData, key) {
			continue
		}
		var obj map[string]any
		if len(raw) == 0 {
			obj = map[string]any{}
		} else if err := json.Unmarshal(raw, &obj); err != nil {
			return fmt.Errorf("parse canvasViewInfo: %w", err)
		}
		obj["chartExtRequest"] = map[string]any{}
		payload, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		viewData, err := s.Panel.GetViewData(string(payload))
		if err != nil {
			return err
		}
		if viewData != nil && viewData.Data != nil && len(viewData.Data.SourceFields) > 0 {
			sourceFieldsDTOList = append(sourceFieldsDTOList, viewData.Data.SourceFields...)
		}
	}
	s.logger().Printf("copy: panel=%s sourceFields count=%d", panelID, len(sourceFieldsDTOList))

	var sourceDatasetNeedDeal []*ResourceTreeModelV2
	var sourceDatasourceNeedDeal []*ResourceTreeModelV2
	var sourcePanelNeedDeal []*ResourceTreeModelV2

	hasPushBackDatasetGroup := map[string]struct{}{}
	hasPushBackDatasourceGroup := map[string]struct{}{}

	for _, sourceField := range sourceFieldsDTOList {
		if _, ok := hasPushBackDatasetGroup[sourceField.DatasetGroupID]; !ok {
			pushBackLevel(sourceDatasets, &sourceDatasetNeedDeal, sourceField.DatasetGroupID)
			hasPushBackDatasetGroup[sourceField.DatasetGroupID] = struct{}{}
		}
		if _, ok := hasPushBackDatasourceGroup[sourceField.DatasourceID]; !ok {
			pushBackLevel(sourceDataSources, &sourceDatasourceNeedDeal, sourceField.DatasourceID)
			hasPushBackDatasourceGroup[sourceField.DatasourceID] = struct{}{}
		}
	}

	pushBackLevel(sourcePanels, &sourcePanelNeedDeal, panelID)
	s.logger().Printf("copy: panel=%s needDeal datasource=%d dataset=%d panel=%d", panelID, len(sourceDatasourceNeedDeal), len(sourceDatasetNeedDeal), len(sourcePanelNeedDeal))

	datasourceTree := filterByParent(sourceDatasourceNeedDeal, "0")
	buildTree(datasourceTree, sourceDatasourceNeedDeal)

	datasetTree := filterByParent(sourceDatasetNeedDeal, "0")
	buildTree(datasetTree, sourceDatasetNeedDeal)

	panelTree := filterByParent(sourcePanelNeedDeal, "0")
	buildTree(panelTree, sourcePanelNeedDeal)

	var datasourcePairs []TreePair
	var datasetPairs []TreePair
	var panelPairs []TreePair

	buildSourceTargetTreeMap(targetDatasourceTree, datasourceTree, &datasourcePairs, "datasource", moveInfo)
	buildSourceTargetTreeMap(targetDatasetTree, datasetTree, &datasetPairs, "dataset", moveInfo)
	if moveResourceType == "folder" {
		panelPairs, err = buildFolderPanelPairs(panelID, sourcePanels, targetPanelTree, panelIdMap, busiFlag, moveInfo)
		if err != nil {
			return err
		}
	} else {
		buildSourceTargetTreeMap(targetPanelTree, panelTree, &panelPairs, busiFlag, moveInfo)
	}
	s.logger().Printf("copy: panel=%s treePairs datasource=%d dataset=%d panel=%d", panelID, len(datasourcePairs), len(datasetPairs), len(panelPairs))

	if err := s.createResourcePairs(datasourcePairs, "datasource", sourceOrgID, targetOrgID,
		datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
		moveResourceType, linkMap, idLinkMap, moveInfo, panelIdMap); err != nil {
		return err
	}

	var targetDatasetsAfterCreate []*ResourceTreeModelV2
	findResource(pairTargets(datasourcePairs), &targetDatasetsAfterCreate, "0")
	for _, r := range targetDatasetsAfterCreate {
		datasourceIdMap[r.SourceID] = r.ID
	}
	s.logger().Printf("copy: panel=%s datasourceIdMap size=%d", panelID, len(datasourceIdMap))

	if err := s.createResourcePairs(datasetPairs, "dataset", sourceOrgID, targetOrgID,
		datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
		moveResourceType, linkMap, idLinkMap, moveInfo, panelIdMap); err != nil {
		return err
	}
	s.logger().Printf("copy: panel=%s datasetGroupIdMap size=%d datasetFieldIdMap size=%d", panelID, len(datasetGroupIdMap), len(datasetFieldIdMap))

	if err := s.createResourcePairs(panelPairs, busiFlag, sourceOrgID, targetOrgID,
		datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
		moveResourceType, linkMap, idLinkMap, moveInfo, panelIdMap); err != nil {
		return err
	}

	return nil
}

func (s *CopyV2ResourceService) collectFallbackSourceFields(view map[string]any, datasetCache map[string]*DatasetDetailsV2) ([]SourceFieldsDTO, error) {
	datasetID := firstNonEmptyString(
		toString(view["tableId"]),
		toString(view["datasetGroupId"]),
		toString(view["sourceTableId"]),
	)
	if datasetID == "" {
		return nil, nil
	}

	details := datasetCache[datasetID]
	if details == nil {
		var err error
		details, err = s.DataSet.GetDatasetDetails(datasetID)
		if err != nil {
			return nil, err
		}
		if details == nil {
			return nil, nil
		}
		datasetCache[datasetID] = details
	}

	datasourceIDs := map[string]struct{}{}
	collectDatasourceIDsFromUnion(details.Union, datasourceIDs)
	for _, field := range details.AllFields {
		if datasourceID := field.GetString("datasourceId"); datasourceID != "" {
			datasourceIDs[datasourceID] = struct{}{}
		}
	}

	var out []SourceFieldsDTO
	for datasourceID := range datasourceIDs {
		out = append(out, SourceFieldsDTO{
			DatasourceID:   datasourceID,
			DatasetGroupID: details.ID,
			DatasetTableID: datasetID,
		})
	}
	return out, nil
}

func collectDatasourceIDsFromUnion(unions []DatasetUnionDTO, datasourceIDs map[string]struct{}) {
	for _, union := range unions {
		if union.CurrentDs != nil {
			if datasourceID := strings.TrimSpace(union.CurrentDs.DatasourceID); datasourceID != "" {
				datasourceIDs[datasourceID] = struct{}{}
			}
		}
		for _, field := range union.CurrentDsFields {
			if datasourceID := field.GetString("datasourceId"); datasourceID != "" {
				datasourceIDs[datasourceID] = struct{}{}
			}
		}
		if len(union.ChildrenDs) > 0 {
			collectDatasourceIDsFromUnion(union.ChildrenDs, datasourceIDs)
		}
	}
}

func (s *CopyV2ResourceService) ensurePanelFolderTree(sourceRoot *ResourceTreeModelV2,
	sourcePanels, targetPanels []*ResourceTreeModelV2,
	targetOrgID string, panelIdMap map[string]string) error {
	if sourceRoot == nil {
		return errors.New("source folder is nil")
	}
	if sourceRoot.Leaf {
		return fmt.Errorf("source node is not folder: %s", sourceRoot.ID)
	}

	if err := s.User.SwitchOrg(targetOrgID); err != nil {
		return err
	}

	targetChildrenIndex := buildChildrenIndex(targetPanels)
	sourceByID := buildResourceIDIndex(sourcePanels)
	pathNodes, err := findResourcePath(sourceByID, sourceRoot.ID)
	if err != nil {
		return err
	}

	parentID := "0"
	for _, folder := range pathNodes {
		targetFolder, err := s.ensureOrCreatePanelFolder(parentID, folder.Name, folder.ID, targetOrgID, targetChildrenIndex)
		if err != nil {
			return err
		}
		if folder.ID != "" {
			panelIdMap[folder.ID] = targetFolder.ID
		}
		parentID = targetFolder.ID
	}

	return s.ensurePanelChildFolders(sourceRoot, parentID, targetOrgID, targetChildrenIndex, panelIdMap)
}

func (s *CopyV2ResourceService) ensurePanelChildFolders(sourceNode *ResourceTreeModelV2, targetParentID, targetOrgID string,
	targetChildrenIndex map[string][]*ResourceTreeModelV2, panelIdMap map[string]string) error {
	for _, child := range sourceNode.Children {
		if child == nil || child.Leaf {
			continue
		}

		targetFolder, err := s.ensureOrCreatePanelFolder(targetParentID, child.Name, child.ID, targetOrgID, targetChildrenIndex)
		if err != nil {
			return err
		}
		if child.ID != "" {
			panelIdMap[child.ID] = targetFolder.ID
		}
		if err := s.ensurePanelChildFolders(child, targetFolder.ID, targetOrgID, targetChildrenIndex, panelIdMap); err != nil {
			return err
		}
	}
	return nil
}

func (s *CopyV2ResourceService) ensureOrCreatePanelFolder(parentID, name, sourceID, targetOrgID string,
	targetChildrenIndex map[string][]*ResourceTreeModelV2) (*ResourceTreeModelV2, error) {
	parentID = normalizePID(parentID)
	for _, child := range targetChildrenIndex[parentID] {
		if child != nil && !child.Leaf && child.Name == name && isNumericID(child.ID) {
			return child, nil
		}
	}

	if s.DB != nil {
		existingID, err := s.findExistingPanelFolderID(targetOrgID, parentID, name)
		if err != nil {
			return nil, err
		}
		if existingID != "" {
			folder := &ResourceTreeModelV2{
				ID:       existingID,
				Name:     name,
				Leaf:     false,
				Children: []*ResourceTreeModelV2{},
				ParentID: parentID,
			}
			targetChildrenIndex[parentID] = append(targetChildrenIndex[parentID], folder)
			if _, ok := targetChildrenIndex[existingID]; !ok {
				targetChildrenIndex[existingID] = []*ResourceTreeModelV2{}
			}
			return folder, nil
		}
	}

	newID, err := s.createPanelFolderWithFallback(sourceID, name, parentID, targetOrgID)
	if err != nil {
		return nil, err
	}
	folder := &ResourceTreeModelV2{
		ID:       newID,
		Name:     name,
		Leaf:     false,
		Children: []*ResourceTreeModelV2{},
		ParentID: parentID,
	}
	targetChildrenIndex[parentID] = append(targetChildrenIndex[parentID], folder)
	if _, ok := targetChildrenIndex[newID]; !ok {
		targetChildrenIndex[newID] = []*ResourceTreeModelV2{}
	}
	return folder, nil
}

func (s *CopyV2ResourceService) createPanelFolderWithFallback(sourceID, targetName, targetPid, targetOrgID string) (string, error) {
	pid, err := s.Panel.CreateFolderV2(CreateFolderRequest{Pid: targetPid, Name: targetName})
	if err == nil && isNumericID(pid) {
		return pid, nil
	}

	if s.DB == nil {
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("create panel folder failed: invalid id=%s and db executor is nil", pid)
	}

	fallbackID, fallbackErr := s.clonePanelFolderBySQL(sourceID, targetName, targetPid, targetOrgID)
	if fallbackErr != nil {
		if err != nil {
			return "", fmt.Errorf("create panel folder failed: api error=%v, sql fallback error=%w", err, fallbackErr)
		}
		return "", fmt.Errorf("create panel folder failed: invalid id=%s, sql fallback error=%w", pid, fallbackErr)
	}
	return fallbackID, nil
}

func (s *CopyV2ResourceService) createResourcePairs(pairs []TreePair, resType, sourceOrgID, targetOrgID string,
	datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap map[string]string,
	moveResourceType string, linkMap, idLinkMap map[string]string, moveInfo MoveInfo, panelIdMap map[string]string) error {

	for _, pair := range pairs {
		if err := s.createResource(pair.Target, sourceOrgID, targetOrgID, resType,
			datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
			moveResourceType, linkMap, idLinkMap, moveInfo, panelIdMap); err != nil {
			return err
		}
	}
	return nil
}

func (s *CopyV2ResourceService) createResource(resource *ResourceTreeModelV2, sourceOrgID, targetOrgID, resType string,
	datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap map[string]string,
	moveResourceType string, linkMap, idLinkMap map[string]string, moveInfo MoveInfo, panelIdMap map[string]string) error {
	if resource.ID != "" && !isNumericID(resource.ID) {
		s.logger().Printf("copy: invalid target id detected type=%s name=%s id=%s, recreate it", resType, resource.Name, resource.ID)
		resource.ID = ""
	}
	resource.ParentID = normalizePID(resource.ParentID)

	if resource.ID == "" {
		if !resource.Leaf {
			if err := s.User.SwitchOrg(targetOrgID); err != nil {
				return err
			}

			req := CreateFolderRequest{Pid: resource.ParentID, Name: resource.Name}
			if resType == "datasource" {
				folder, err := s.DataSource.CreateFolderV2(req)
				if err != nil {
					return err
				}
				resource.ID = folder.ID
			} else if resType == "dataset" {
				folder, err := s.DataSet.CreateFolderV2(req)
				if err != nil {
					return err
				}
				resource.ID = folder.ID
			} else {
				pid, err := s.Panel.CreateFolderV2(req)
				if err != nil {
					return err
				}
				resource.ID = pid
				panelIdMap[resource.SourceID] = pid
			}
		} else {
			if resType == "datasource" {
				if err := s.User.SwitchOrg(sourceOrgID); err != nil {
					return err
				}
				datasource, err := s.DataSource.GetDatasource(resource.SourceID)
				if err != nil {
					return err
				}

				createReq := CreateResourceRequest2{}
				copyDatasourceToCreateRequest(&createReq, datasource)
				createReq.Pid = resource.ParentID
				createReq.Name = resource.Name
				createReq.ID = nil

				if err := s.User.SwitchOrg(targetOrgID); err != nil {
					return err
				}
				v2, err := s.DataSource.CreateV2(createReq)
				if err != nil {
					if isDuplicateNameError(err) && s.DB != nil {
						existingID, resolveErr := s.findExistingDatasourceID(targetOrgID, resource.ParentID, resource.Name)
						if resolveErr != nil {
							return fmt.Errorf("create datasource failed and resolve existing datasource failed: %w; original error: %v", resolveErr, err)
						}
						if existingID != "" {
							datasourceIdMap[resource.SourceID] = existingID
							resource.ID = existingID
							s.logger().Printf("copy: datasource reused by sql lookup source=%s target=%s name=%s", resource.SourceID, resource.ID, resource.Name)
						} else {
							return err
						}
					} else if isMissingExcelDatasourceFileError(err) && s.DB != nil {
						cloneID, cloneErr := s.cloneDatasourceBySQL(resource.SourceID, resource.Name, resource.ParentID, targetOrgID)
						if cloneErr != nil {
							return fmt.Errorf("create datasource failed because excel file is missing: %v; sql clone fallback failed: %w", err, cloneErr)
						}
						datasourceIdMap[resource.SourceID] = cloneID
						resource.ID = cloneID
						s.logger().Printf("copy: datasource cloned by sql source=%s target=%s name=%s", resource.SourceID, resource.ID, resource.Name)
					} else {
						return err
					}
				} else {
					datasourceIdMap[resource.SourceID] = v2.ID
					resource.ID = v2.ID
					s.logger().Printf("copy: datasource created source=%s target=%s name=%s", resource.SourceID, resource.ID, resource.Name)
				}
			} else if resType == "dataset" {
				snowFlake := NewSnowFlake(1, 1)
				if err := s.User.SwitchOrg(sourceOrgID); err != nil {
					return err
				}
				datasetDetails, err := s.DataSet.GetDatasetDetails(resource.SourceID)
				if err != nil {
					return err
				}
				createReq := CreateDatasetRequestV2{NodeType: "dataset", IsCross: datasetDetails.IsCross}
				createReq.Name = datasetDetails.Name
				createReq.Pid = resource.ParentID
				createReq.Name = resource.Name

				var unionDTOList []CreateDatasetUnionDTO
				var tableFields []TableField
				dealDatasetUnion(&unionDTOList, datasetDetails.Union, datasetFieldIdMap, datasourceIdMap, datasetTableIdMap, &tableFields, snowFlake)
				createReq.Union = unionDTOList

				var tableFields4Alias []TableField
				for _, field := range tableFields {
					tableFields4Alias = append(tableFields4Alias, field.Clone())
				}

				for _, f := range datasetDetails.AllFields {
					originName := f.GetString("originName")
					for i := range tableFields4Alias {
						if tableFields4Alias[i].GetString("originName") == originName {
							tableFields4Alias[i].SetString("name", f.GetString("name"))
							break
						}
					}
				}

				allFields := datasetDetails.AllFields
				for _, field := range allFields {
					if field.GetString("datasourceId") == "" {
						newField := field.Clone()
						originName := newField.GetString("originName")
						for k, v := range datasetFieldIdMap {
							var replaceErr error
							originName, replaceErr = javaRegexReplaceAll(originName, k, v)
							if replaceErr != nil {
								return replaceErr
							}
						}
						newField.SetString("originName", originName)
						newID := fmt.Sprint(snowFlake.NextID())
						newField.SetAny("id", newID)
						newField.SetAny("datasetGroupId", nil)
						datasetFieldIdMap[field.GetString("id")] = newID
						tableFields4Alias = append(tableFields4Alias, newField)
					}
				}

				createReq.AllFields = tableFields4Alias

				if err := s.User.SwitchOrg(targetOrgID); err != nil {
					return err
				}

				payload, err := json.Marshal(createReq)
				if err != nil {
					return err
				}
				requestStr := string(payload)
				for k, v := range datasourceIdMap {
					requestStr, err = javaRegexReplaceAll(requestStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetFieldIdMap {
					requestStr, err = javaRegexReplaceAll(requestStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetTableIdMap {
					requestStr, err = javaRegexReplaceAll(requestStr, k, v)
					if err != nil {
						return err
					}
				}

				dataset, err := s.DataSet.CreateDataset(requestStr)
				if err != nil {
					if s.DB != nil && isDatasetCreateSQLError(err) {
						s.logger().Printf("copy: dataset api create failed, try sql clone source=%s name=%s err=%v", resource.SourceID, resource.Name, err)
						datasetID, cloneErr := s.cloneDatasetBySQL(resource.SourceID, resource.Name, resource.ParentID, targetOrgID, datasourceIdMap, datasetTableIdMap, datasetFieldIdMap)
						if cloneErr != nil {
							return fmt.Errorf("create dataset api failed: %v; sql clone fallback failed: %w", err, cloneErr)
						}
						datasetGroupIdMap[resource.SourceID] = datasetID
						resource.ID = datasetID
						s.logger().Printf("copy: dataset cloned by sql source=%s target=%s name=%s fields=%d", resource.SourceID, resource.ID, resource.Name, len(datasetFieldIdMap))
					} else {
						return err
					}
				} else {
					allFieldsCreated := dataset.AllFields
					for _, tableField := range allFieldsCreated {
						if tableField.GetString("datasourceId") == "" {
							for k, v := range datasetFieldIdMap {
								if v == tableField.GetString("id") {
									for _, originalField := range allFields {
										if originalField.GetString("id") == k {
											datasetFieldNameMap[originalField.GetString("dataeaseName")] = tableField.GetString("dataeaseName")
											break
										}
									}
								}
							}
						}
					}

					datasetGroupIdMap[resource.SourceID] = dataset.ID
					resource.ID = dataset.ID
					s.logger().Printf("copy: dataset created source=%s target=%s name=%s fields=%d", resource.SourceID, resource.ID, resource.Name, len(datasetFieldIdMap))
				}
			} else {
				if err := s.User.SwitchOrg(sourceOrgID); err != nil {
					return err
				}

				tempCopyName := fmt.Sprintf("%s_%s", resource.Name, moveInfo.TargetOrg)
				copyReq := CopyPanelRequestV2{NodeType: "leaf", Type: resType, ID: resource.SourceID, Name: tempCopyName}
				panelID, err := s.Panel.CopyPanel(copyReq)
				if err != nil {
					return err
				}

				panelDetails, err := s.Panel.GetPanelDetails(GetPanelDetailsRequestV2{ID: resource.SourceID, BusiFlag: resType, Source: "main"})
				if err != nil {
					return err
				}

				copyReq.ID = panelID
				copyDetails, err := s.Panel.GetCopyPanelDetails(panelID, resType)
				if err != nil {
					return err
				}

				if s.DB == nil {
					return errors.New("db executor is nil")
				}
				saveCanvasReq := SaveCanvasRequest{}
				copyCopyPanelDetailsToSaveCanvas(&saveCanvasReq, copyDetails)
				if panelDetails != nil {
					saveCanvasReq.Pid = panelDetails.Pid
				}
				saveCanvasReq.Status = publishedPanelStatus

				savePayload, err := json.Marshal(saveCanvasReq)
				if err != nil {
					return err
				}
				saveCanvasStr := string(savePayload)
				for k, v := range datasourceIdMap {
					saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetFieldIdMap {
					saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetGroupIdMap {
					saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetTableIdMap {
					saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
					if err != nil {
						return err
					}
				}
				for k, v := range datasetFieldNameMap {
					saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
					if err != nil {
						return err
					}
				}
				if moveResourceType == "folder" {
					for k, v := range linkMap {
						saveCanvasStr, err = javaRegexReplaceAll(saveCanvasStr, k, v)
						if err != nil {
							return err
						}
					}
				}

				sID, err := s.Panel.SaveCanvas(saveCanvasStr)
				if err != nil {
					return err
				}
				if isPanelType(resType) {
					panelIdMap[resource.SourceID] = sID
				}

				updateDataVisSQL := "update data_visualization_info set pid = '%s' , org_id = '%s' where id = '%s'"

				logger := s.logger()
				logger.Printf("copy: update db start panel=%s", sID)
				rootPath, err := s.buildRootPathByParent(resource.ParentID)
				if err != nil {
					return err
				}

				if rootPath == "" {
					updatePerBusiSQL := "update per_busi_resource set org_id = '%s' , pid = '%s' where id = '%s'"

					if _, err := s.DB.Update(fmt.Sprintf(updateDataVisSQL, resource.ParentID, targetOrgID, sID)); err != nil {
						return err
					}
					if _, err := s.DB.Update(fmt.Sprintf(updatePerBusiSQL, targetOrgID, resource.ParentID, sID)); err != nil {
						return err
					}
				} else {
					updatePerBusiSQL := "update per_busi_resource set org_id = '%s' , pid = '%s' , root_path = '%s' where id = '%s'"

					if _, err := s.DB.Update(fmt.Sprintf(updateDataVisSQL, resource.ParentID, targetOrgID, sID)); err != nil {
						return err
					}
					if _, err := s.DB.Update(fmt.Sprintf(updatePerBusiSQL, targetOrgID, resource.ParentID, rootPath, sID)); err != nil {
						return err
					}
				}

				logger.Printf("copy: update db end panel=%s", sID)

				if moveResourceType == "folder" {
					if err := s.Panel.SwitchLink(sID); err != nil {
						return err
					}
					editReq := EditPanelUuidRequest{UUID: linkMap[idLinkMap[resource.SourceID]], ResourceID: sID}
					if err := s.Panel.EditLink(editReq); err != nil {
						return err
					}
				}

				if err := s.User.SwitchOrg(targetOrgID); err != nil {
					return err
				}
				updateReq := UpdatePanelNameRequest{Name: resource.Name, NodeType: "leaf", ID: sID, Type: resType}
				if err := s.Panel.UpdatePanelName(updateReq); err != nil {
					return err
				}
				if err := s.syncPanelNameBySQL(sID, resource.Name); err != nil {
					return err
				}
				if err := s.syncPanelStatusBySQL(sID, publishedPanelStatus); err != nil {
					return err
				}
				publishReq := UpdatePublishStatusRequest{ID: sID, Name: resource.Name, Status: publishedPanelStatus, Type: resType}
				if err := s.Panel.UpdatePublishStatus(publishReq); err != nil {
					return err
				}
			}
		}
	} else {
		if resource.Leaf {
			if resType == "datasource" {
				datasourceIdMap[resource.SourceID] = resource.ID
				s.logger().Printf("copy: datasource reused source=%s target=%s name=%s", resource.SourceID, resource.ID, resource.Name)
			} else if isPanelType(resType) {
				panelIdMap[resource.SourceID] = resource.ID
			} else if resType == "dataset" {
				datasetGroupIdMap[resource.SourceID] = resource.ID
				s.logger().Printf("copy: dataset reused source=%s target=%s name=%s", resource.SourceID, resource.ID, resource.Name)

				if err := s.User.SwitchOrg(sourceOrgID); err != nil {
					return err
				}
				sourceDatasetDetails, err := s.DataSet.GetDatasetDetails(resource.SourceID)
				if err != nil {
					return err
				}

				if err := s.User.SwitchOrg(targetOrgID); err != nil {
					return err
				}
				targetDatasetDetails, err := s.DataSet.GetDatasetDetails(resource.ID)
				if err != nil {
					return err
				}

				for _, field := range sourceDatasetDetails.AllFields {
					for _, targetField := range targetDatasetDetails.AllFields {
						if datasetGroupIdMap[field.GetString("datasetGroupId")] == targetField.GetString("datasetGroupId") {
							if (field.GetString("datasourceId") != "" && field.GetString("originName") == targetField.GetString("originName")) ||
								(field.GetString("datasourceId") == "" && field.GetString("name") == targetField.GetString("name")) {
								datasetTableIdMap[field.GetString("datasetTableId")] = targetField.GetString("datasetTableId")
								datasetFieldIdMap[field.GetString("id")] = targetField.GetString("id")
								if targetField.GetString("datasourceId") == "" {
									datasetFieldNameMap[field.GetString("dataeaseName")] = targetField.GetString("dataeaseName")
								}
								break
							}
						}
					}
				}
			} else if isPanelType(resType) {
				panelIdMap[resource.SourceID] = resource.ID
			}
		}
	}

	if len(resource.Children) > 0 {
		for _, child := range resource.Children {
			child.ParentID = resource.ID
			if err := s.createResource(child, sourceOrgID, targetOrgID, resType,
				datasourceIdMap, datasetFieldIdMap, datasetFieldNameMap, datasetGroupIdMap, datasetTableIdMap,
				moveResourceType, linkMap, idLinkMap, moveInfo, panelIdMap); err != nil {
				return err
			}
		}
	}

	return nil
}

func dealDatasetUnion(unionDTOList *[]CreateDatasetUnionDTO, unionDTOS []DatasetUnionDTO,
	datasetFieldIdMap, datasourceIdMap, datasetTableIdMap map[string]string,
	tableFields *[]TableField, snowFlake *SnowFlake) {

	fieldIDCounter := time.Now().UnixMilli()
	datasetTableID := fmt.Sprint(snowFlake.NextID())

	for _, union := range unionDTOS {
		unionDTO := CreateDatasetUnionDTO{}
		unionDTO.CurrentDs = &CreateDatasetCurrentDsDTO{}
		unionDTO.UnionToParent = union.UnionToParent
		unionDTO.ChildrenDs = []any{}

		if union.CurrentDs != nil {
			unionDTO.CurrentDs.ID = union.CurrentDs.ID
			unionDTO.CurrentDs.TableName = union.CurrentDs.TableName
			unionDTO.CurrentDs.DatasourceID = union.CurrentDs.DatasourceID
			unionDTO.CurrentDs.Type = union.CurrentDs.Type
			if strings.TrimSpace(unionDTO.CurrentDs.Type) == "" {
				unionDTO.CurrentDs.Type = "db"
			}
			unionDTO.CurrentDs.Info = union.CurrentDs.Info
			unionDTO.CurrentDs.SQLVariableDetails = union.CurrentDs.SQLVariableDetails
		}

		unionDTO.CurrentDsFields = union.CurrentDsFields
		for _, field := range unionDTO.CurrentDsFields {
			newField := field
			newID := fmt.Sprint(fieldIDCounter)
			fieldIDCounter++
			datasetFieldIdMap[field.GetString("id")] = newID
			datasetTableIdMap[field.GetString("datasetTableId")] = datasetTableID
			newField.SetAny("id", newID)
			newField.SetAny("datasetTableId", datasetTableID)
			newField.SetAny("datasetGroupId", nil)
			newField.SetAny("datasourceId", datasourceIdMap[field.GetString("datasourceId")])
			*tableFields = append(*tableFields, newField)
		}

		if unionDTO.CurrentDs != nil {
			unionDTO.CurrentDs.DatasourceID = datasourceIdMap[unionDTO.CurrentDs.DatasourceID]
			unionDTO.CurrentDs.ID = datasetTableIdMap[unionDTO.CurrentDs.ID]
		}

		*unionDTOList = append(*unionDTOList, unionDTO)

		if len(union.ChildrenDs) > 0 {
			var childrenUnionDTOList []CreateDatasetUnionDTO
			dealDatasetUnion(&childrenUnionDTOList, union.ChildrenDs, datasetFieldIdMap, datasourceIdMap, datasetTableIdMap, tableFields, snowFlake)
		}
	}
}

func buildSourceTargetTreeMap(targetTree, sourceTree []*ResourceTreeModelV2, pairs *[]TreePair, resType string, moveInfo MoveInfo) {
	if len(targetTree) > 0 {
		children := targetTree[0].Children
		for _, d := range sourceTree {
			targetName := transformResourceName(d.Name, resType, moveInfo)
			if len(children) == 0 {
				resource := &ResourceTreeModelV2{Name: targetName, Leaf: d.Leaf, ParentID: "0", Children: []*ResourceTreeModelV2{}, SourceID: d.ID}
				*pairs = append(*pairs, TreePair{Source: d, Target: resource})
			} else {
				found := findResourceByName(children, targetName)
				if found != nil {
					if len(found.Children) == 0 {
						found.Children = []*ResourceTreeModelV2{}
					}
					found.SourceID = d.ID
					found.ParentID = "0"
					*pairs = append(*pairs, TreePair{Source: d, Target: found})
				} else {
					resource := &ResourceTreeModelV2{Name: targetName, Leaf: d.Leaf, ParentID: "0", Children: []*ResourceTreeModelV2{}, SourceID: d.ID}
					*pairs = append(*pairs, TreePair{Source: d, Target: resource})
				}
			}
		}

		if len(children) > 0 {
			var needRemove []*ResourceTreeModelV2
			for _, c := range children {
				found := false
				for _, s := range sourceTree {
					if transformResourceName(s.Name, resType, moveInfo) == c.Name {
						found = true
						break
					}
				}
				if !found {
					needRemove = append(needRemove, c)
				}
			}
			if len(needRemove) > 0 {
				targetTree[0].Children = removeResources(children, needRemove)
			}
		}
	}

	for _, pair := range *pairs {
		buildTargetTree(pair.Source.Children, &pair.Target.Children, pair.Target.ID, resType, moveInfo)
	}
}

func buildTargetTree(sourceChildren []*ResourceTreeModelV2, targetChildren *[]*ResourceTreeModelV2, pid, resType string, moveInfo MoveInfo) {
	for _, s := range sourceChildren {
		targetName := transformResourceName(s.Name, resType, moveInfo)
		children := *targetChildren
		if len(children) == 0 {
			resource := &ResourceTreeModelV2{Name: targetName, Leaf: s.Leaf, ParentID: pid, SourceID: s.ID, Children: []*ResourceTreeModelV2{}}
			children = append(children, resource)
			*targetChildren = children
			buildTargetTree(s.Children, &resource.Children, resource.ID, resType, moveInfo)
		} else {
			found := findResourceByName(children, targetName)
			if found == nil {
				resource := &ResourceTreeModelV2{Name: targetName, Leaf: s.Leaf, ParentID: pid, SourceID: s.ID, Children: []*ResourceTreeModelV2{}}
				children = append(children, resource)
				*targetChildren = children
				buildTargetTree(s.Children, &resource.Children, resource.ID, resType, moveInfo)
			} else {
				found.SourceID = s.ID
				if len(found.Children) == 0 {
					found.Children = []*ResourceTreeModelV2{}
				}
				buildTargetTree(s.Children, &found.Children, found.ID, resType, moveInfo)
			}
		}
	}

	if len(*targetChildren) > 0 {
		var needRemove []*ResourceTreeModelV2
		for _, c := range *targetChildren {
			found := false
			for _, s := range sourceChildren {
				if transformResourceName(s.Name, resType, moveInfo) == c.Name {
					found = true
					break
				}
			}
			if !found {
				needRemove = append(needRemove, c)
			}
		}
		if len(needRemove) > 0 {
			remaining := removeResources(*targetChildren, needRemove)
			*targetChildren = remaining
		}
	}
}

func buildTree(tree []*ResourceTreeModelV2, originalList []*ResourceTreeModelV2) {
	for _, node := range tree {
		var children []*ResourceTreeModelV2
		for _, s := range originalList {
			if s.ParentID == node.ID {
				children = append(children, s)
			}
		}
		node.Children = children
		buildTree(children, originalList)
	}
}

func pushBackLevel(resources []*ResourceTreeModelV2, modelLevels *[]*ResourceTreeModelV2, id string) {
	var found *ResourceTreeModelV2
	for _, resource := range resources {
		if resource.ID == id {
			found = resource
			break
		}
	}
	if found != nil && found.ID != "0" {
		found.Children = nil
		if !containsResource(*modelLevels, found.ID) {
			*modelLevels = append(*modelLevels, found)
		}
		pushBackLevel(resources, modelLevels, found.ParentID)
	}
}

func transformResourceName(sourceResource, resType string, moveInfo MoveInfo) string {
	return sourceResource
}

func findResource(dataDTOList []*ResourceTreeModelV2, allResource *[]*ResourceTreeModelV2, parentID string) {
	for _, d := range dataDTOList {
		d.ParentID = parentID
		*allResource = append(*allResource, d)
		if !d.Leaf && len(d.Children) > 0 {
			findResource(d.Children, allResource, d.ID)
		}
	}
}

func (s *CopyV2ResourceService) refreshCache(targetOrgID, resType string) error {
	logger := s.logger()

	logger.Printf("copy: wait 10s to refresh cache")
	for i := 10; i >= 1; i-- {
		logger.Printf("copy: countdown %d", i)
		time.Sleep(1 * time.Second)
	}

	logger.Printf("copy: refresh cache start")
	if err := s.User.SwitchOrg(targetOrgID); err != nil {
		return err
	}

	req := CreateFolderRequest{Name: "刷新缓存", Pid: "0"}
	id, err := s.Panel.CreateFolderV2(req)
	if err != nil {
		return err
	}
	if err := s.Panel.DeletePanelFolder(id, resType); err != nil {
		return err
	}
	logger.Printf("copy: refresh cache end")
	return nil
}

func (s *CopyV2ResourceService) cloneDatasourceBySQL(sourceID, targetName, targetPid, targetOrgID string) (string, error) {
	if s.DB == nil {
		return "", errors.New("db executor is nil")
	}

	snowFlake := NewSnowFlake(1, 1)
	newID := fmt.Sprint(snowFlake.NextID())
	now := time.Now().UnixMilli()
	escapedName := escapeSQLString(targetName)

	insertDatasourceSQL := fmt.Sprintf(
		"insert into core_datasource (id,name,description,type,pid,edit_type,configuration,create_time,update_time,update_by,create_by,status,qrtz_instance,task_status,enable_data_fill) "+
			"select '%s','%s',description,type,'%s',edit_type,configuration,%d,%d,update_by,create_by,status,qrtz_instance,task_status,enable_data_fill "+
			"from core_datasource where id = '%s'",
		newID, escapedName, targetPid, now, now, sourceID,
	)

	affected, err := s.DB.Update(insertDatasourceSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone core_datasource affected rows=%d source=%s", affected, sourceID)
	}

	rootPath, err := s.buildRootPathByParent(targetPid)
	if err != nil {
		return "", err
	}

	rootPathValue := "null"
	if rootPath != "" {
		rootPathValue = fmt.Sprintf("'%s'", escapeSQLString(rootPath))
	}

	insertPermSQL := fmt.Sprintf(
		"insert into per_busi_resource (id,name,rt_id,org_id,pid,root_path,leaf,extra_flag,extra_flag1,create_time,creator) "+
			"select '%s','%s',rt_id,'%s','%s',%s,leaf,extra_flag,extra_flag1,%d,creator "+
			"from per_busi_resource where id = '%s'",
		newID, escapedName, targetOrgID, targetPid, rootPathValue, now, sourceID,
	)

	affected, err = s.DB.Update(insertPermSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone per_busi_resource affected rows=%d source=%s", affected, sourceID)
	}

	return newID, nil
}

func (s *CopyV2ResourceService) cloneDatasetBySQL(sourceID, targetName, targetPid, targetOrgID string,
	datasourceIdMap, datasetTableIdMap, datasetFieldIdMap map[string]string) (string, error) {
	if s.DB == nil {
		return "", errors.New("db executor is nil")
	}

	targetPid = normalizePID(targetPid)
	snowFlake := NewSnowFlake(1, 1)
	newDatasetID := fmt.Sprint(snowFlake.NextID())
	now := time.Now().UnixMilli()
	escapedName := escapeSQLString(targetName)

	tableRows, err := s.DB.QueryString(fmt.Sprintf(
		"select id as value from core_dataset_table where dataset_group_id = '%s' order by id",
		escapeSQLString(sourceID),
	))
	if err != nil {
		return "", err
	}
	if len(tableRows) == 0 {
		return "", fmt.Errorf("source dataset tables not found source=%s", sourceID)
	}

	fieldRows, err := s.DB.QueryString(fmt.Sprintf(
		"select id as value from core_dataset_table_field where dataset_group_id = '%s' order by id",
		escapeSQLString(sourceID),
	))
	if err != nil {
		return "", err
	}
	if len(fieldRows) == 0 {
		return "", fmt.Errorf("source dataset fields not found source=%s", sourceID)
	}

	tableIDMap := map[string]string{}
	for _, row := range tableRows {
		sourceTableID := strings.TrimSpace(row.Value)
		if sourceTableID == "" {
			continue
		}
		targetTableID := strings.TrimSpace(datasetTableIdMap[sourceTableID])
		if targetTableID == "" {
			targetTableID = fmt.Sprint(snowFlake.NextID())
			datasetTableIdMap[sourceTableID] = targetTableID
		}
		tableIDMap[sourceTableID] = targetTableID
	}

	fieldIDMap := map[string]string{}
	for _, row := range fieldRows {
		sourceFieldID := strings.TrimSpace(row.Value)
		if sourceFieldID == "" {
			continue
		}
		targetFieldID := strings.TrimSpace(datasetFieldIdMap[sourceFieldID])
		if targetFieldID == "" {
			targetFieldID = fmt.Sprint(snowFlake.NextID())
			datasetFieldIdMap[sourceFieldID] = targetFieldID
		}
		fieldIDMap[sourceFieldID] = targetFieldID
	}

	textReplacements := map[string]string{sourceID: newDatasetID}
	for k, v := range datasourceIdMap {
		textReplacements[k] = v
	}
	for k, v := range tableIDMap {
		textReplacements[k] = v
	}
	for k, v := range fieldIDMap {
		textReplacements[k] = v
	}

	insertGroupSQL := fmt.Sprintf(
		"insert into core_dataset_group (id,name,pid,level,node_type,type,mode,info,create_by,create_time,qrtz_instance,sync_status,update_by,last_update_time,union_sql,is_cross) "+
			"select '%s','%s','%s',level,node_type,type,mode,%s,create_by,%d,qrtz_instance,sync_status,update_by,last_update_time,%s,is_cross "+
			"from core_dataset_group where id = '%s'",
		newDatasetID,
		escapedName,
		escapeSQLString(targetPid),
		buildReplaceExpr("info", textReplacements),
		now,
		buildReplaceExpr("union_sql", textReplacements),
		escapeSQLString(sourceID),
	)
	affected, err := s.DB.Update(insertGroupSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone core_dataset_group affected rows=%d source=%s", affected, sourceID)
	}

	rootPath, err := s.buildRootPathByParent(targetPid)
	if err != nil {
		return "", err
	}

	rootPathValue := "null"
	if rootPath != "" {
		rootPathValue = fmt.Sprintf("'%s'", escapeSQLString(rootPath))
	}

	insertPermSQL := fmt.Sprintf(
		"insert into per_busi_resource (id,name,rt_id,org_id,pid,root_path,leaf,extra_flag,extra_flag1,create_time,creator) "+
			"select '%s','%s',rt_id,'%s','%s',%s,leaf,extra_flag,extra_flag1,%d,creator "+
			"from per_busi_resource where id = '%s'",
		newDatasetID, escapedName, targetOrgID, targetPid, rootPathValue, now, escapeSQLString(sourceID),
	)
	affected, err = s.DB.Update(insertPermSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone per_busi_resource(dataset) affected rows=%d source=%s", affected, sourceID)
	}

	datasourceExpr := buildCaseExpr("datasource_id", datasourceIdMap)
	for sourceTableID, targetTableID := range tableIDMap {
		insertTableSQL := fmt.Sprintf(
			"insert into core_dataset_table (id,name,table_name,datasource_id,dataset_group_id,type,info,sql_variable_details) "+
				"select '%s',name,table_name,%s,'%s',type,%s,%s "+
				"from core_dataset_table where id = '%s'",
			targetTableID,
			datasourceExpr,
			newDatasetID,
			buildReplaceExpr("info", textReplacements),
			buildReplaceExpr("sql_variable_details", textReplacements),
			escapeSQLString(sourceTableID),
		)
		affected, err = s.DB.Update(insertTableSQL)
		if err != nil {
			return "", err
		}
		if affected != 1 {
			return "", fmt.Errorf("clone core_dataset_table affected rows=%d sourceTable=%s", affected, sourceTableID)
		}
	}

	datasetTableExpr := buildCaseExpr("dataset_table_id", tableIDMap)
	for sourceFieldID, targetFieldID := range fieldIDMap {
		insertFieldSQL := fmt.Sprintf(
			"insert into core_dataset_table_field (id,datasource_id,dataset_table_id,dataset_group_id,chart_id,origin_name,name,description,dataease_name,field_short_name,group_list,other_group,group_type,type,size,de_type,de_extract_type,ext_field,checked,column_index,last_sync_time,accuracy,date_format,date_format_type,params,order_checked) "+
				"select '%s',%s,%s,'%s',chart_id,%s,name,description,dataease_name,field_short_name,group_list,other_group,group_type,type,size,de_type,de_extract_type,ext_field,checked,column_index,last_sync_time,accuracy,date_format,date_format_type,%s,order_checked "+
				"from core_dataset_table_field where id = '%s'",
			targetFieldID,
			datasourceExpr,
			datasetTableExpr,
			newDatasetID,
			buildReplaceExpr("origin_name", textReplacements),
			buildReplaceExpr("params", textReplacements),
			escapeSQLString(sourceFieldID),
		)
		affected, err = s.DB.Update(insertFieldSQL)
		if err != nil {
			return "", err
		}
		if affected != 1 {
			return "", fmt.Errorf("clone core_dataset_table_field affected rows=%d sourceField=%s", affected, sourceFieldID)
		}
	}

	return newDatasetID, nil
}

func (s *CopyV2ResourceService) findExistingDatasourceID(targetOrgID, targetPid, targetName string) (string, error) {
	if s.DB == nil {
		return "", errors.New("db executor is nil")
	}

	targetPid = normalizePID(targetPid)
	query := fmt.Sprintf(
		"select d.id "+
			"from core_datasource d "+
			"join per_busi_resource p on p.id = d.id "+
			"where p.org_id = '%s' and d.pid = '%s' and d.name = '%s' "+
			"order by d.create_time desc, d.id desc limit 1",
		escapeSQLString(targetOrgID),
		escapeSQLString(targetPid),
		escapeSQLString(targetName),
	)

	rows, err := s.DB.QueryString(query)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", nil
	}
	return strings.TrimSpace(rows[0].Value), nil
}

func (s *CopyV2ResourceService) findExistingPanelFolderID(targetOrgID, targetPid, targetName string) (string, error) {
	if s.DB == nil {
		return "", errors.New("db executor is nil")
	}

	targetPid = normalizePID(targetPid)
	query := fmt.Sprintf(
		"select d.id "+
			"from data_visualization_info d "+
			"join per_busi_resource p on p.id = d.id "+
			"where p.org_id = '%s' and d.pid = '%s' and d.name = '%s' and d.node_type = 'folder' "+
			"order by d.id desc limit 1",
		escapeSQLString(targetOrgID),
		escapeSQLString(targetPid),
		escapeSQLString(targetName),
	)

	rows, err := s.DB.QueryString(query)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", nil
	}
	return strings.TrimSpace(rows[0].Value), nil
}

func (s *CopyV2ResourceService) clonePanelFolderBySQL(sourceID, targetName, targetPid, targetOrgID string) (string, error) {
	if s.DB == nil {
		return "", errors.New("db executor is nil")
	}

	targetPid = normalizePID(targetPid)
	snowFlake := NewSnowFlake(1, 1)
	newID := fmt.Sprint(snowFlake.NextID())
	now := time.Now().UnixMilli()
	escapedName := escapeSQLString(targetName)

	insertPanelSQL := fmt.Sprintf(
		"insert into data_visualization_info (id,name,pid,org_id,level,node_type,type,canvas_style_data,component_data,mobile_layout,status,self_watermark_status,sort,create_time,create_by,update_time,update_by,remark,source,delete_flag,delete_time,delete_by,version,content_id,check_version) "+
			"select '%s','%s','%s','%s',level,node_type,type,canvas_style_data,component_data,mobile_layout,status,self_watermark_status,sort,%d,create_by,%d,update_by,remark,source,delete_flag,delete_time,delete_by,version,content_id,check_version "+
			"from data_visualization_info where id = '%s'",
		newID, escapedName, targetPid, targetOrgID, now, now, sourceID,
	)

	affected, err := s.DB.Update(insertPanelSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone data_visualization_info affected rows=%d source=%s", affected, sourceID)
	}

	rootPath, err := s.buildRootPathByParent(targetPid)
	if err != nil {
		return "", err
	}

	rootPathValue := "null"
	if rootPath != "" {
		rootPathValue = fmt.Sprintf("'%s'", escapeSQLString(rootPath))
	}

	insertPermSQL := fmt.Sprintf(
		"insert into per_busi_resource (id,name,rt_id,org_id,pid,root_path,leaf,extra_flag,extra_flag1,create_time,creator) "+
			"select '%s','%s',rt_id,'%s','%s',%s,leaf,extra_flag,extra_flag1,%d,creator "+
			"from per_busi_resource where id = '%s'",
		newID, escapedName, targetOrgID, targetPid, rootPathValue, now, sourceID,
	)

	affected, err = s.DB.Update(insertPermSQL)
	if err != nil {
		return "", err
	}
	if affected != 1 {
		return "", fmt.Errorf("clone per_busi_resource affected rows=%d source=%s", affected, sourceID)
	}

	return newID, nil
}

func (s *CopyV2ResourceService) buildRootPathByParent(parentID string) (string, error) {
	if parentID == "" || parentID == "0" {
		return "", nil
	}

	query := fmt.Sprintf("select root_path as rootPath from per_busi_resource where id = '%s'", parentID)
	rows, err := s.DB.QueryRootPath(query)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 || strings.TrimSpace(rows[0].RootPath) == "" {
		return parentID, nil
	}
	return rows[0].RootPath + "," + parentID, nil
}

func (s *CopyV2ResourceService) syncPanelNameBySQL(panelID, targetName string) error {
	if s.DB == nil {
		return errors.New("db executor is nil")
	}

	escapedName := escapeSQLString(targetName)
	updatePanelSQL := fmt.Sprintf("update data_visualization_info set name = '%s' where id = '%s'", escapedName, panelID)
	affected, err := s.DB.Update(updatePanelSQL)
	if err != nil {
		return err
	}
	if affected > 1 {
		return fmt.Errorf("sync data_visualization_info name affected rows=%d panel=%s", affected, panelID)
	}

	updatePermSQL := fmt.Sprintf("update per_busi_resource set name = '%s' where id = '%s'", escapedName, panelID)
	affected, err = s.DB.Update(updatePermSQL)
	if err != nil {
		return err
	}
	if affected > 1 {
		return fmt.Errorf("sync per_busi_resource name affected rows=%d panel=%s", affected, panelID)
	}

	return nil
}

func (s *CopyV2ResourceService) syncPanelStatusBySQL(panelID string, status int) error {
	if s.DB == nil {
		return errors.New("db executor is nil")
	}

	updatePanelSQL := fmt.Sprintf("update data_visualization_info set status = %d where id = '%s'", status, panelID)
	affected, err := s.DB.Update(updatePanelSQL)
	if err != nil {
		return err
	}
	if affected > 1 {
		return fmt.Errorf("sync data_visualization_info status affected rows=%d panel=%s", affected, panelID)
	}

	return nil
}

func buildReplaceExpr(column string, replacements map[string]string) string {
	expr := column
	for _, key := range sortedReplacementKeys(replacements) {
		expr = fmt.Sprintf("replace(%s, '%s', '%s')", expr, escapeSQLString(key), escapeSQLString(replacements[key]))
	}
	return expr
}

func buildCaseExpr(column string, replacements map[string]string) string {
	if len(replacements) == 0 {
		return column
	}
	var b strings.Builder
	b.WriteString("case ")
	for _, key := range sortedReplacementKeys(replacements) {
		b.WriteString(fmt.Sprintf("when %s = '%s' then '%s' ", column, escapeSQLString(key), escapeSQLString(replacements[key])))
	}
	b.WriteString("else ")
	b.WriteString(column)
	b.WriteString(" end")
	return b.String()
}

func sortedReplacementKeys(replacements map[string]string) []string {
	keys := make([]string, 0, len(replacements))
	for key := range replacements {
		if strings.TrimSpace(key) == "" {
			continue
		}
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) == len(keys[j]) {
			return keys[i] < keys[j]
		}
		return len(keys[i]) > len(keys[j])
	})
	return keys
}

func isDatasetCreateSQLError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "path=/de2api/datasetTree/save") && strings.Contains(msg, "SQL ERROR:")
}

func isMissingExcelDatasourceFileError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "path=/de2api/datasource/save") &&
		strings.Contains(msg, "/opt/dataease2.0/data/excel/") &&
		strings.Contains(msg, "No such file or directory")
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func (s *CopyV2ResourceService) logger() Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return log.New(os.Stdout, "", log.LstdFlags)
}

type Logger interface {
	Printf(format string, v ...any)
	Println(v ...any)
}

// Services

type DataSourceService interface {
	CreateV2(req CreateResourceRequest2) (*DatasourceV2, error)
	CreateFolderV2(req CreateFolderRequest) (*CreateFolderModel, error)
	GetDatasource(id string) (*DatasourceV2, error)
}

type DataSetService interface {
	CreateDataset(request string) (*DatasetDetailsV2, error)
	GetDatasetDetails(id string) (*DatasetDetailsV2, error)
	CreateFolderV2(req CreateFolderRequest) (*DatasetGroupV2, error)
}

type PanelService interface {
	GetPanelDetails(req GetPanelDetailsRequestV2) (*PanelDetailsModelV2, error)
	GetViewData(request string) (*ViewDataModel, error)
	CreateFolderV2(req CreateFolderRequest) (string, error)
	CopyPanel(req CopyPanelRequestV2) (string, error)
	GetCopyPanelDetails(panelID, busiFlag string) (*CopyPanelDetails, error)
	SaveCanvas(request string) (string, error)
	SwitchLink(panelID string) error
	GetLinkDetails(panelID string) (*PanelLinkModel, error)
	EditLink(req EditPanelUuidRequest) error
	UpdatePanelName(req UpdatePanelNameRequest) error
	UpdatePublishStatus(req UpdatePublishStatusRequest) error
	DeletePanelFolder(folderID, busiFlag string) error
}

type DeptService interface {
	ListOrgTree(req OrgTreeRequest) ([]*OrgTreeModel, error)
	CreateOrg(req CreateOrgRequest) (string, error)
}

type ResourceService interface {
	Tree(req GetResourceTreeRequestV2) ([]*ResourceTreeModelV2, error)
}

type UserService interface {
	SwitchOrg(orgID string) error
}

type DBExecutor interface {
	QueryRootPath(sql string) ([]PanelRootPathModel, error)
	QueryString(sql string) ([]StringValueModel, error)
	Update(sql string) (int, error)
}

type PropertyReader interface {
	Get(path, key string) (string, error)
}

type StringValueModel struct {
	Value string
}

// Models

type MoveInfo struct {
	SourceOrg string `json:"source_org"`
	TargetOrg string `json:"target_org"`
}

func (m MoveInfo) String() string {
	return fmt.Sprintf("source=%s target=%s", m.SourceOrg, m.TargetOrg)
}

type OrgTreeRequest struct {
	Desc    bool `json:"desc"`
	Keyword any  `json:"keyword"`
}

type OrgTreeModel struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Children []*OrgTreeModel `json:"children"`
}

type CreateOrgRequest struct {
	Name string `json:"name"`
	Pid  string `json:"pid"`
}

type GetResourceTreeRequestV2 struct {
	BusiFlag string `json:"busiFlag"`
}

type ResourceTreeModelV2 struct {
	ID       string                 `json:"id"`
	Name     string                 `json:"name"`
	Leaf     bool                   `json:"leaf"`
	Children []*ResourceTreeModelV2 `json:"children"`
	ParentID string                 `json:"parentId"`
	SourceID string                 `json:"sourceId"`
}

type GetPanelDetailsRequestV2 struct {
	ID       string `json:"id"`
	BusiFlag string `json:"busiFlag"`
	Source   string `json:"source"`
}

type PanelDetailsModelV2 struct {
	ID             string                     `json:"id"`
	Name           string                     `json:"name"`
	Pid            string                     `json:"pid"`
	CanvasViewInfo map[string]json.RawMessage `json:"canvasViewInfo"`
	ComponentData  string                     `json:"componentData"`
}

type ViewDataModel struct {
	Data *ViewDataModelData `json:"data"`
}

type ViewDataModelData struct {
	SourceFields []SourceFieldsDTO `json:"sourceFields"`
}

type SourceFieldsDTO struct {
	ID             string `json:"id"`
	DatasourceID   string `json:"datasourceId"`
	DatasetTableID string `json:"datasetTableId"`
	DatasetGroupID string `json:"datasetGroupId"`
}

type CopyPanelRequestV2 struct {
	NodeType string `json:"nodeType"`
	Name     string `json:"name"`
	Type     string `json:"type"`
	ID       string `json:"id"`
	Pid      string `json:"pid"`
}

type CopyPanelDetails struct {
	ID                  string                     `json:"id"`
	Name                string                     `json:"name"`
	Pid                 string                     `json:"pid"`
	OrgID               string                     `json:"orgId"`
	NodeType            string                     `json:"nodeType"`
	Type                string                     `json:"type"`
	CanvasStyleData     string                     `json:"canvasStyleData"`
	ComponentData       string                     `json:"componentData"`
	MobileLayout        bool                       `json:"mobileLayout"`
	Status              int                        `json:"status"`
	SelfWatermarkStatus bool                       `json:"selfWatermarkStatus"`
	CreateTime          int64                      `json:"createTime"`
	CreateBy            string                     `json:"createBy"`
	CreatorName         any                        `json:"creatorName"`
	UpdateTime          int64                      `json:"updateTime"`
	UpdateBy            string                     `json:"updateBy"`
	UpdateName          any                        `json:"updateName"`
	CanvasViewInfo      map[string]json.RawMessage `json:"canvasViewInfo"`
	Weight              any                        `json:"weight"`
}

type SaveCanvasRequest struct {
	CanvasStyleData     string                     `json:"canvasStyleData"`
	ComponentData       string                     `json:"componentData"`
	CanvasViewInfo      map[string]json.RawMessage `json:"canvasViewInfo"`
	ID                  string                     `json:"id"`
	Name                string                     `json:"name"`
	Pid                 string                     `json:"pid"`
	Status              int                        `json:"status"`
	SelfWatermarkStatus bool                       `json:"selfWatermarkStatus"`
	Type                string                     `json:"type"`
	CreatorName         any                        `json:"creatorName"`
	UpdateName          any                        `json:"updateName"`
	CreateTime          int64                      `json:"createTime"`
	UpdateTime          int64                      `json:"updateTime"`
	WatermarkInfo       any                        `json:"watermarkInfo"`
	Weight              any                        `json:"weight"`
	MobileLayout        bool                       `json:"mobileLayout"`
	DataState           string                     `json:"dataState"`
	OptType             string                     `json:"optType"`
}

type EditPanelUuidRequest struct {
	ResourceID string `json:"resourceId"`
	UUID       string `json:"uuid"`
}

type UpdatePanelNameRequest struct {
	NodeType string `json:"nodeType"`
	Name     string `json:"name"`
	Type     string `json:"type"`
	ID       string `json:"id"`
}

type UpdatePublishStatusRequest struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status int    `json:"status"`
	Type   string `json:"type"`
}

type PanelLinkModel struct {
	UUID string `json:"uuid"`
}

type PanelRootPathModel struct {
	RootPath string `json:"rootPath"`
}

type DatasourceV2 struct {
	ID                  string `json:"id"`
	Pid                 string `json:"pid"`
	Name                string `json:"name"`
	Description         any    `json:"description"`
	Type                string `json:"type"`
	Configuration       string `json:"configuration"`
	APIConfigurationStr any    `json:"apiConfigurationStr"`
}

type CreateResourceRequest2 struct {
	ID               any    `json:"id"`
	Name             string `json:"name"`
	Description      any    `json:"description"`
	Type             string `json:"type"`
	APIConfiguration any    `json:"apiConfiguration"`
	Configuration    string `json:"configuration"`
	Pid              string `json:"pid"`
}

type CreateFolderRequest struct {
	NodeType string `json:"nodeType"`
	Pid      string `json:"pid"`
	Name     string `json:"name"`
}

type CreateFolderModel struct {
	ID string `json:"id"`
}

type DatasetGroupV2 struct {
	ID string `json:"id"`
}

type DatasetDetailsV2 struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Pid       string            `json:"pid"`
	IsCross   bool              `json:"isCross"`
	Union     []DatasetUnionDTO `json:"union"`
	AllFields []TableField      `json:"allFields"`
}

type DatasetUnionDTO struct {
	CurrentDs       *DatasetCurrentDsDTO `json:"currentDs"`
	CurrentDsFields []TableField         `json:"currentDsFields"`
	ChildrenDs      []DatasetUnionDTO    `json:"childrenDs"`
	UnionToParent   *UnionToParentDTO    `json:"unionToParent"`
}

type DatasetCurrentDsDTO struct {
	ID                 string `json:"id"`
	Name               any    `json:"name"`
	TableName          string `json:"tableName"`
	DatasourceID       string `json:"datasourceId"`
	DatasetGroupID     any    `json:"datasetGroupId"`
	Type               string `json:"type"`
	Info               string `json:"info"`
	SQLVariableDetails any    `json:"sqlVariableDetails"`
	Fields             any    `json:"fields"`
	LastUpdateTime     any    `json:"lastUpdateTime"`
	Status             any    `json:"status"`
}

type UnionToParentDTO struct {
	UnionType     string `json:"unionType"`
	UnionFields   []any  `json:"unionFields"`
	ParentDs      any    `json:"parentDs"`
	CurrentDs     any    `json:"currentDs"`
	ParentSQLObj  any    `json:"parentSQLObj"`
	CurrentSQLObj any    `json:"currentSQLObj"`
}

type CreateDatasetRequestV2 struct {
	NodeType  string                  `json:"nodeType"`
	Name      string                  `json:"name"`
	Pid       string                  `json:"pid"`
	IsCross   bool                    `json:"isCross"`
	Union     []CreateDatasetUnionDTO `json:"union"`
	AllFields []TableField            `json:"allFields"`
}

type CreateDatasetUnionDTO struct {
	CurrentDs       *CreateDatasetCurrentDsDTO `json:"currentDs"`
	CurrentDsFields []TableField               `json:"currentDsFields"`
	ChildrenDs      []any                      `json:"childrenDs"`
	UnionToParent   *UnionToParentDTO          `json:"unionToParent"`
}

type CreateDatasetCurrentDsDTO struct {
	SQLVariableDetails any    `json:"sqlVariableDetails"`
	TableName          string `json:"tableName"`
	Type               string `json:"type"`
	DatasourceID       string `json:"datasourceId"`
	ID                 string `json:"id"`
	Info               string `json:"info"`
}

type TableField map[string]any

func (f TableField) Clone() TableField {
	cloned := TableField{}
	for k, v := range f {
		cloned[k] = v
	}
	return cloned
}

func (f TableField) GetString(key string) string {
	return toString(f[key])
}

func (f TableField) SetString(key, val string) {
	f[key] = val
}

func (f TableField) SetAny(key string, val any) {
	f[key] = val
}

type TreePair struct {
	Source *ResourceTreeModelV2
	Target *ResourceTreeModelV2
}

// Helpers

func splitPath(path string) []string {
	path = strings.TrimSpace(path)
	if path == "" {
		return []string{}
	}
	parts := strings.Split(path, "/")
	var out []string
	for _, p := range parts {
		if strings.TrimSpace(p) != "" {
			out = append(out, p)
		}
	}
	return out
}

func findOrgByName(nodes []*OrgTreeModel, name string) *OrgTreeModel {
	for _, node := range nodes {
		if node.Name == name {
			return node
		}
	}
	return nil
}

func findOrgByPath(nodes []*OrgTreeModel, path []string, index int) (*OrgTreeModel, error) {
	current := nodes
	var found *OrgTreeModel
	for j := 0; j <= index; j++ {
		name := path[j]
		found = findOrgByName(current, name)
		if found != nil && j < index {
			current = found.Children
		} else if found != nil && j == index {
			return found, nil
		} else {
			return nil, fmt.Errorf("org node not found: %s", name)
		}
	}
	return nil, errors.New("org node not found")
}

func filterByParent(nodes []*ResourceTreeModelV2, parentID string) []*ResourceTreeModelV2 {
	var out []*ResourceTreeModelV2
	for _, node := range nodes {
		if node.ParentID == parentID {
			out = append(out, node)
		}
	}
	return out
}

func findResourceByName(nodes []*ResourceTreeModelV2, name string) *ResourceTreeModelV2 {
	for _, node := range nodes {
		if node.Name == name {
			return node
		}
	}
	return nil
}

func containsResource(nodes []*ResourceTreeModelV2, id string) bool {
	for _, node := range nodes {
		if node.ID == id {
			return true
		}
	}
	return false
}

func removeResources(nodes []*ResourceTreeModelV2, toRemove []*ResourceTreeModelV2) []*ResourceTreeModelV2 {
	removeSet := map[*ResourceTreeModelV2]struct{}{}
	for _, r := range toRemove {
		removeSet[r] = struct{}{}
	}
	var remaining []*ResourceTreeModelV2
	for _, node := range nodes {
		if _, ok := removeSet[node]; !ok {
			remaining = append(remaining, node)
		}
	}
	return remaining
}

func pairTargets(pairs []TreePair) []*ResourceTreeModelV2 {
	var out []*ResourceTreeModelV2
	for _, pair := range pairs {
		out = append(out, pair.Target)
	}
	return out
}

func buildChildrenIndex(resources []*ResourceTreeModelV2) map[string][]*ResourceTreeModelV2 {
	index := map[string][]*ResourceTreeModelV2{}
	for _, resource := range resources {
		if resource == nil {
			continue
		}
		parentID := strings.TrimSpace(resource.ParentID)
		if parentID == "" {
			parentID = "0"
		}
		index[parentID] = append(index[parentID], resource)
	}
	return index
}

func buildResourceIDIndex(resources []*ResourceTreeModelV2) map[string]*ResourceTreeModelV2 {
	index := map[string]*ResourceTreeModelV2{}
	for _, resource := range resources {
		if resource == nil || strings.TrimSpace(resource.ID) == "" {
			continue
		}
		index[resource.ID] = resource
	}
	return index
}

func findResourcePath(resourceByID map[string]*ResourceTreeModelV2, targetID string) ([]*ResourceTreeModelV2, error) {
	targetID = strings.TrimSpace(targetID)
	if targetID == "" {
		return nil, errors.New("target id is empty")
	}

	current, ok := resourceByID[targetID]
	if !ok {
		return nil, fmt.Errorf("resource id not found: %s", targetID)
	}

	var reversed []*ResourceTreeModelV2
	for current != nil && current.ID != "0" {
		reversed = append(reversed, current)
		parentID := strings.TrimSpace(current.ParentID)
		if parentID == "" || parentID == "0" {
			break
		}
		next, exists := resourceByID[parentID]
		if !exists {
			return nil, fmt.Errorf("resource parent id not found: %s", parentID)
		}
		current = next
	}

	path := make([]*ResourceTreeModelV2, 0, len(reversed))
	for i := len(reversed) - 1; i >= 0; i-- {
		path = append(path, reversed[i])
	}
	return path, nil
}

func buildFolderPanelPairs(panelID string, sourcePanels, targetPanelTree []*ResourceTreeModelV2,
	panelIDMap map[string]string, resType string, moveInfo MoveInfo) ([]TreePair, error) {
	var sourcePanel *ResourceTreeModelV2
	for _, panel := range sourcePanels {
		if panel != nil && panel.ID == panelID {
			sourcePanel = panel
			break
		}
	}
	if sourcePanel == nil {
		return nil, fmt.Errorf("panel not found in source tree: %s", panelID)
	}

	targetParentID := normalizePID(panelIDMap[sourcePanel.ParentID])
	targetName := transformResourceName(sourcePanel.Name, resType, moveInfo)

	var targetPanels []*ResourceTreeModelV2
	findResource(targetPanelTree, &targetPanels, "0")

	var targetPanel *ResourceTreeModelV2
	for _, panel := range targetPanels {
		if panel == nil || !panel.Leaf {
			continue
		}
		if panel.Name == targetName && normalizePID(panel.ParentID) == targetParentID && isNumericID(panel.ID) {
			targetPanel = panel
			break
		}
	}
	if targetPanel == nil {
		targetPanel = &ResourceTreeModelV2{
			Name:     targetName,
			Leaf:     true,
			ParentID: targetParentID,
			Children: []*ResourceTreeModelV2{},
		}
	}
	targetPanel.SourceID = sourcePanel.ID
	targetPanel.ParentID = targetParentID

	return []TreePair{{Source: sourcePanel, Target: targetPanel}}, nil
}

func applyPanelIDMapToPairs(pairs []TreePair, panelIDMap map[string]string) {
	for _, pair := range pairs {
		applyPanelIDMap(pair.Target, panelIDMap)
	}
}

func applyPanelIDMap(node *ResourceTreeModelV2, panelIDMap map[string]string) {
	if node == nil {
		return
	}
	if mappedID, ok := panelIDMap[node.SourceID]; ok && strings.TrimSpace(mappedID) != "" {
		node.ID = mappedID
	}
	for _, child := range node.Children {
		applyPanelIDMap(child, panelIDMap)
		if node.ID != "" {
			child.ParentID = node.ID
		}
	}
}

func copyDatasourceToCreateRequest(dst *CreateResourceRequest2, src *DatasourceV2) {
	if src == nil || dst == nil {
		return
	}
	dst.ID = src.ID
	dst.Name = src.Name
	dst.Description = src.Description
	dst.Type = src.Type
	dst.Configuration = src.Configuration
	dst.Pid = src.Pid
}

func copyCopyPanelDetailsToSaveCanvas(dst *SaveCanvasRequest, src *CopyPanelDetails) {
	if src == nil || dst == nil {
		return
	}
	dst.CanvasStyleData = src.CanvasStyleData
	dst.ComponentData = src.ComponentData
	dst.CanvasViewInfo = src.CanvasViewInfo
	dst.ID = src.ID
	dst.Name = src.Name
	dst.Pid = src.Pid
	dst.Status = src.Status
	dst.SelfWatermarkStatus = src.SelfWatermarkStatus
	dst.Type = src.Type
	dst.CreatorName = src.CreatorName
	dst.UpdateName = src.UpdateName
	dst.CreateTime = src.CreateTime
	dst.UpdateTime = src.UpdateTime
	dst.Weight = src.Weight
	dst.MobileLayout = src.MobileLayout
	dst.DataState = "ready"
	dst.OptType = "copy"
}

func toString(v any) string {
	if v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%f", t), "0"), ".")
	default:
		return fmt.Sprintf("%v", v)
	}
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}

func normalizePID(pid string) string {
	pid = strings.TrimSpace(pid)
	if pid == "" {
		return "0"
	}
	pid = strings.Trim(pid, "\"")
	if pid == "" || strings.EqualFold(pid, "null") || strings.EqualFold(pid, "<nil>") {
		return "0"
	}
	if regexp.MustCompile(`^\d+$`).MatchString(pid) {
		return pid
	}
	return "0"
}

func isNumericID(id string) bool {
	id = strings.TrimSpace(id)
	if id == "" {
		return false
	}
	return regexp.MustCompile(`^\d+$`).MatchString(id)
}

func isPanelType(resType string) bool {
	switch strings.TrimSpace(resType) {
	case "panel", "dashboard", "dataV":
		return true
	default:
		return false
	}
}

func isDuplicateNameError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "资源名称已存在")
}

func javaRegexReplaceAll(text, pattern, replacement string) (string, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return "", err
	}
	return re.ReplaceAllString(text, replacement), nil
}

// Property reader

type FilePropertyReader struct{}

func (FilePropertyReader) Get(path, key string) (string, error) {
	props, err := loadProperties(path)
	if err != nil {
		return "", err
	}
	val, ok := props[key]
	if !ok {
		return "", fmt.Errorf("property not found: %s", key)
	}
	return val, nil
}

type FixedPathPropertyReader struct {
	Path string
	Base PropertyReader
}

func (r FixedPathPropertyReader) Get(_ string, key string) (string, error) {
	base := r.Base
	if base == nil {
		base = FilePropertyReader{}
	}
	if strings.TrimSpace(r.Path) == "" {
		return "", errors.New("config path is empty")
	}
	return base.Get(r.Path, key)
}

type YAMLPropertyReader struct {
	mu    sync.Mutex
	cache map[string]map[string]any
}

func (r *YAMLPropertyReader) Get(path, key string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("config path is empty")
	}

	data, err := r.load(path)
	if err != nil {
		return "", err
	}

	val, ok := data[key]
	if !ok {
		return "", fmt.Errorf("property not found: %s", key)
	}

	switch v := val.(type) {
	case string:
		return v, nil
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}
}

func (r *YAMLPropertyReader) load(path string) (map[string]any, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.cache == nil {
		r.cache = map[string]map[string]any{}
	}
	if cfg, ok := r.cache[path]; ok {
		return cfg, nil
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	cfg := map[string]any{}
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, err
	}

	r.cache[path] = cfg
	return cfg, nil
}

func loadProperties(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	props := map[string]string{}
	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "//") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		props[key] = val
	}
	return props, nil
}

// Random and IDs

func GenRandomNum() string {
	const maxNum = 36
	chars := []rune("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
	if len(chars) != maxNum {
		return ""
	}
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	var b strings.Builder
	for i := 0; i < 8; i++ {
		idx := r.Intn(maxNum)
		b.WriteRune(chars[idx])
	}
	return b.String()
}

type SnowFlake struct {
	datacenterID int64
	machineID    int64
	sequence     int64
	lastTs       int64
}

const (
	snowflakeStartTimestamp = int64(1719380793000)
	snowflakeSequenceBit    = int64(12)
	snowflakeMachineBit     = int64(5)
	snowflakeDatacenterBit  = int64(5)

	snowflakeMaxSequence   = int64(^(-1 << snowflakeSequenceBit))
	snowflakeMaxMachineNum = int64(^(-1 << snowflakeMachineBit))
	snowflakeMaxDCNum      = int64(^(-1 << snowflakeDatacenterBit))

	snowflakeMachineLeft    = snowflakeSequenceBit
	snowflakeDatacenterLeft = snowflakeSequenceBit + snowflakeMachineBit
	snowflakeTimestampLeft  = snowflakeDatacenterLeft + snowflakeDatacenterBit
)

func NewSnowFlake(datacenterID, machineID int64) *SnowFlake {
	if datacenterID > snowflakeMaxDCNum || datacenterID < 0 {
		panic("datacenter ID out of range")
	}
	if machineID > snowflakeMaxMachineNum || machineID < 0 {
		panic("machine ID out of range")
	}
	return &SnowFlake{datacenterID: datacenterID, machineID: machineID, lastTs: -1}
}

func (s *SnowFlake) NextID() int64 {
	curr := time.Now().UnixMilli()
	if curr < s.lastTs {
		panic("clock moved backwards")
	}
	if curr == s.lastTs {
		s.sequence = (s.sequence + 1) & snowflakeMaxSequence
		if s.sequence == 0 {
			curr = s.nextTimestamp()
		}
	} else {
		s.sequence = 0
	}
	s.lastTs = curr
	return (curr-snowflakeStartTimestamp)<<snowflakeTimestampLeft |
		s.datacenterID<<snowflakeDatacenterLeft |
		s.machineID<<snowflakeMachineLeft |
		s.sequence
}

func (s *SnowFlake) nextTimestamp() int64 {
	ts := time.Now().UnixMilli()
	for ts <= s.lastTs {
		ts = time.Now().UnixMilli()
	}
	return ts
}
