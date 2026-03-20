package runtime

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"copy-panel-tools/go-version/internal/service"

	_ "github.com/go-sql-driver/mysql"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	apiSymmetricKey = "/de2api/symmetricKey"

	apiCreateDatasourceV2  = "/de2api/datasource/save"
	apiCreateDatasourceDir = "/de2api/datasource/createFolder"
	apiGetDatasource       = "/de2api/datasource/get/%s"

	apiCreateDatasetDir = "/de2api/datasetTree/create"
	apiCreateDatasetV2  = "/de2api/datasetTree/save"
	apiGetDatasetDetail = "/de2api/datasetTree/details/%s"

	apiPanelTreeV2         = "/de2api/dataVisualization/tree"
	apiPanelCopyV2         = "/de2api/dataVisualization/copy"
	apiPanelDetailsV2      = "/de2api/dataVisualization/findById"
	apiPanelGetDataV2      = "/de2api/chartData/getData"
	apiPanelSaveCanvasV2   = "/de2api/dataVisualization/saveCanvas"
	apiPanelCopyDetails    = "/de2api/dataVisualization/findCopyResource/%s/%s"
	apiPanelLinkSwitch     = "/de2api/share/switcher/%s"
	apiPanelLinkDetail     = "/de2api/share/detail/%s"
	apiPanelLinkEdit       = "/de2api/share/editUuid"
	apiUpdatePanelName     = "/de2api/dataVisualization/updateBase"
	apiUpdatePublishStatus = "/de2api/dataVisualization/updatePublishStatus"
	apiDeletePanelDir      = "/de2api/dataVisualization/deleteLogic/%s/%s"

	apiOrgTree = "/de2api/org/page/tree"
	apiOrgMake = "/de2api/org/page/create"

	apiDatasetTree = "/de2api/datasetTree/tree"

	apiSwitchOrg = "/de2api/user/switch/%s"
)

type DataEaseClient struct {
	baseURL    string
	accessKey  string
	secretKey  string
	httpClient *http.Client
	mu         sync.Mutex
	symmetric  string
}

func NewDataEaseClient(baseURL, accessKey, secretKey string) (*DataEaseClient, error) {
	if strings.TrimSpace(baseURL) == "" || strings.TrimSpace(accessKey) == "" || strings.TrimSpace(secretKey) == "" {
		return nil, errors.New("baseURL/accessKey/secretKey is required")
	}
	return &DataEaseClient{
		baseURL:   strings.TrimRight(baseURL, "/"),
		accessKey: accessKey,
		secretKey: secretKey,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
	}, nil
}

func (c *DataEaseClient) PostJSON(path string, body any) (json.RawMessage, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return c.request(http.MethodPost, path, payload)
}

func (c *DataEaseClient) PostRaw(path, body string) (json.RawMessage, error) {
	return c.request(http.MethodPost, path, []byte(body))
}

func (c *DataEaseClient) Get(path string) (json.RawMessage, error) {
	return c.request(http.MethodGet, path, nil)
}

func (c *DataEaseClient) Delete(path string) (json.RawMessage, error) {
	return c.request(http.MethodDelete, path, nil)
}

func (c *DataEaseClient) request(method, path string, payload []byte) (json.RawMessage, error) {
	url := c.baseURL + path
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}

	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, err
	}

	signature, token, err := c.signatureAndToken()
	if err != nil {
		return nil, err
	}

	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Language", "zh-CN")
	req.Header.Set("accessKey", c.accessKey)
	req.Header.Set("signature", signature)
	req.Header.Set("x-de-ask-token", token)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	data, _, err := extractData(raw)
	if err != nil {
		return nil, err
	}
	if string(data) == "null" && (path == apiCreateDatasourceV2 || path == apiCreateDatasetV2 || path == apiCreateDatasetDir || path == apiPanelSaveCanvasV2) {
		return nil, fmt.Errorf("api request failed path=%s raw=%s", path, string(raw))
	}
	return data, nil
}

func (c *DataEaseClient) SymmetricKey() (string, error) {
	c.mu.Lock()
	if c.symmetric != "" {
		key := c.symmetric
		c.mu.Unlock()
		return key, nil
	}
	c.mu.Unlock()

	raw, err := c.Get(apiSymmetricKey)
	if err != nil {
		return "", err
	}
	key := strings.TrimSpace(string(raw))
	key = strings.Trim(key, "\"")
	if key == "" {
		return "", errors.New("empty symmetric key")
	}

	c.mu.Lock()
	c.symmetric = key
	c.mu.Unlock()
	return key, nil
}

func (c *DataEaseClient) signatureAndToken() (string, string, error) {
	plain := fmt.Sprintf("%s|%s|%d", c.accessKey, uuid.NewString(), time.Now().UnixMilli())
	signature, err := aesEncrypt(plain, c.secretKey, c.accessKey)
	if err != nil {
		return "", "", err
	}
	claims := jwt.MapClaims{
		"accessKey": c.accessKey,
		"signature": signature,
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	tokenStr, err := token.SignedString([]byte(c.secretKey))
	if err != nil {
		return "", "", err
	}
	return signature, tokenStr, nil
}

func aesEncrypt(src, secretKey, iv string) (string, error) {
	block, err := aes.NewCipher([]byte(secretKey))
	if err != nil {
		return "", err
	}
	if len(iv) != aes.BlockSize {
		return "", fmt.Errorf("invalid iv length: %d", len(iv))
	}
	plain := pkcs5Padding([]byte(src), aes.BlockSize)
	encrypted := make([]byte, len(plain))
	cipher.NewCBCEncrypter(block, []byte(iv)).CryptBlocks(encrypted, plain)
	return base64.StdEncoding.EncodeToString(encrypted), nil
}

func pkcs5Padding(src []byte, blockSize int) []byte {
	padding := blockSize - len(src)%blockSize
	pad := bytes.Repeat([]byte{byte(padding)}, padding)
	return append(src, pad...)
}

type apiEnvelope struct {
	Code any             `json:"code"`
	Data json.RawMessage `json:"data"`
	Msg  any             `json:"msg"`
}

func extractData(raw []byte) (json.RawMessage, string, error) {
	var env apiEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		// Fallback: some endpoints may return plain JSON without envelope.
		return raw, "", nil
	}
	if env.Data == nil {
		return json.RawMessage("null"), fmt.Sprint(env.Code), nil
	}
	return env.Data, fmt.Sprint(env.Code), nil
}

func decodeTo(raw json.RawMessage, out any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func decodeString(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err == nil {
		if id, ok := m["id"]; ok {
			return fmt.Sprintf("%v", id), nil
		}
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err == nil {
		return n.String(), nil
	}
	return "", fmt.Errorf("cannot decode string from %s", string(raw))
}

func isSuccessCode(code string) bool {
	code = strings.TrimSpace(code)
	return code == "" || code == "0" || code == "200" || strings.EqualFold(code, "null")
}

func (c *DataEaseClient) PostJSONExpectOK(path string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}

	url := c.baseURL + path
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}

	signature, token, err := c.signatureAndToken()
	if err != nil {
		return err
	}

	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Language", "zh-CN")
	req.Header.Set("accessKey", c.accessKey)
	req.Header.Set("signature", signature)
	req.Header.Set("x-de-ask-token", token)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	var env apiEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil
	}
	code := fmt.Sprint(env.Code)
	if isSuccessCode(code) {
		return nil
	}
	return fmt.Errorf("api request failed path=%s raw=%s", path, string(raw))
}

type DataSourceAdapter struct {
	api *DataEaseClient
}

func NewDataSourceAdapter(api *DataEaseClient) *DataSourceAdapter {
	return &DataSourceAdapter{api: api}
}

func (a *DataSourceAdapter) CreateV2(req service.CreateResourceRequest2) (*service.DatasourceV2, error) {
	data, err := a.api.PostJSON(apiCreateDatasourceV2, req)
	if err != nil {
		return nil, err
	}
	var out service.DatasourceV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	if out.ID == "" {
		if id, err := decodeString(data); err == nil {
			out.ID = id
		}
	}
	if out.ID == "" {
		return nil, fmt.Errorf("create datasource failed: empty id, raw=%s", string(data))
	}
	return &out, nil
}

func (a *DataSourceAdapter) CreateFolderV2(req service.CreateFolderRequest) (*service.CreateFolderModel, error) {
	if strings.TrimSpace(req.NodeType) == "" {
		req.NodeType = "folder"
	}
	data, err := a.api.PostJSON(apiCreateDatasourceDir, req)
	if err != nil {
		return nil, err
	}
	var out service.CreateFolderModel
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *DataSourceAdapter) GetDatasource(id string) (*service.DatasourceV2, error) {
	data, err := a.api.Get(fmt.Sprintf(apiGetDatasource, id))
	if err != nil {
		return nil, err
	}
	var out service.DatasourceV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	out.Configuration, err = a.normalizeConfiguration(out.Type, out.Configuration)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *DataSourceAdapter) normalizeConfiguration(dsType, config string) (string, error) {
	config = strings.TrimSpace(config)
	if config == "" {
		return config, nil
	}

	// Older versions return Base64(JSON) already.
	if decoded, err := base64.StdEncoding.DecodeString(config); err == nil && json.Valid(decoded) {
		if strings.EqualFold(dsType, "Excel") {
			return sanitizeExcelConfiguration(config)
		}
		return config, nil
	}

	// Newer versions return AES-encrypted payload; convert it to Base64(JSON) required by save API.
	key, err := a.api.SymmetricKey()
	if err != nil {
		return "", err
	}
	plain, err := symmetricDecrypt(config, key)
	if err != nil {
		return "", err
	}
	normalized := base64.StdEncoding.EncodeToString([]byte(plain))
	if strings.EqualFold(dsType, "Excel") {
		return sanitizeExcelConfiguration(normalized)
	}
	return normalized, nil
}

type DataSetAdapter struct {
	api *DataEaseClient
}

func NewDataSetAdapter(api *DataEaseClient) *DataSetAdapter { return &DataSetAdapter{api: api} }

func (a *DataSetAdapter) CreateDataset(request string) (*service.DatasetDetailsV2, error) {
	data, err := a.api.PostRaw(apiCreateDatasetV2, request)
	if err != nil {
		return nil, err
	}
	if string(data) == "null" {
		return nil, fmt.Errorf("create dataset failed: endpoint=%s raw=null", apiCreateDatasetV2)
	}
	var out service.DatasetDetailsV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	if out.ID == "" {
		if id, err := decodeString(data); err == nil {
			out.ID = id
		}
	}
	if out.ID == "" {
		return nil, fmt.Errorf("create dataset failed: endpoint=%s empty id, raw=%s", apiCreateDatasetV2, string(data))
	}
	return &out, nil
}

func symmetricDecrypt(ciphertextBase64, keyBase64 string) (string, error) {
	key, err := base64.StdEncoding.DecodeString(keyBase64)
	if err != nil {
		return "", err
	}
	ciphertext, err := base64.StdEncoding.DecodeString(ciphertextBase64)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	if len(ciphertext) == 0 || len(ciphertext)%aes.BlockSize != 0 {
		return "", errors.New("invalid ciphertext length")
	}

	iv := []byte("0000000000000000")
	plain := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(plain, ciphertext)
	plain, err = pkcs5Unpadding(plain)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}

func pkcs5Unpadding(src []byte) ([]byte, error) {
	if len(src) == 0 {
		return nil, errors.New("empty plaintext")
	}
	padding := int(src[len(src)-1])
	if padding <= 0 || padding > len(src) {
		return nil, errors.New("invalid padding")
	}
	return src[:len(src)-padding], nil
}

func sanitizeExcelConfiguration(configBase64 string) (string, error) {
	decoded, err := base64.StdEncoding.DecodeString(configBase64)
	if err != nil {
		return "", err
	}
	var sheets []map[string]any
	if err := json.Unmarshal(decoded, &sheets); err != nil {
		return "", err
	}

	changed := false
	for _, sheet := range sheets {
		rawFields, ok := sheet["fields"].([]any)
		if !ok || len(rawFields) == 0 {
			continue
		}
		hasChecked := false
		for _, f := range rawFields {
			field, ok := f.(map[string]any)
			if !ok {
				continue
			}
			if checked, ok := field["checked"].(bool); ok && checked {
				hasChecked = true
				break
			}
		}
		if hasChecked {
			continue
		}

		for _, f := range rawFields {
			field, ok := f.(map[string]any)
			if !ok {
				continue
			}
			field["checked"] = true
		}
		changed = true
	}

	if !changed {
		return configBase64, nil
	}
	encoded, err := json.Marshal(sheets)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(encoded), nil
}

func (a *DataSetAdapter) GetDatasetDetails(id string) (*service.DatasetDetailsV2, error) {
	data, err := a.api.PostRaw(fmt.Sprintf(apiGetDatasetDetail, id), "{}")
	if err != nil {
		return nil, err
	}
	var out service.DatasetDetailsV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *DataSetAdapter) CreateFolderV2(req service.CreateFolderRequest) (*service.DatasetGroupV2, error) {
	if strings.TrimSpace(req.NodeType) == "" {
		req.NodeType = "folder"
	}
	data, err := a.api.PostJSON(apiCreateDatasetDir, req)
	if err != nil {
		return nil, err
	}
	var out service.DatasetGroupV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type PanelAdapter struct {
	api *DataEaseClient
}

func NewPanelAdapter(api *DataEaseClient) *PanelAdapter { return &PanelAdapter{api: api} }

func (a *PanelAdapter) GetPanelDetails(req service.GetPanelDetailsRequestV2) (*service.PanelDetailsModelV2, error) {
	data, err := a.api.PostJSON(apiPanelDetailsV2, req)
	if err != nil {
		return nil, err
	}
	var out service.PanelDetailsModelV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *PanelAdapter) GetViewData(request string) (*service.ViewDataModel, error) {
	data, err := a.api.PostRaw(apiPanelGetDataV2, request)
	if err != nil {
		return nil, err
	}
	var out service.ViewDataModel
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *PanelAdapter) CreateFolderV2(req service.CreateFolderRequest) (string, error) {
	if strings.TrimSpace(req.NodeType) == "" {
		req.NodeType = "folder"
	}
	data, err := a.api.PostJSON(apiPanelSaveCanvasV2, req)
	if err != nil {
		return "", err
	}
	id, err := decodeString(data)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(id) == "" {
		return "", fmt.Errorf("create panel folder failed: empty id, raw=%s", string(data))
	}
	return id, nil
}

func (a *PanelAdapter) CopyPanel(req service.CopyPanelRequestV2) (string, error) {
	data, err := a.api.PostJSON(apiPanelCopyV2, req)
	if err != nil {
		return "", err
	}
	return decodeString(data)
}

func (a *PanelAdapter) GetCopyPanelDetails(panelID, busiFlag string) (*service.CopyPanelDetails, error) {
	data, err := a.api.Get(fmt.Sprintf(apiPanelCopyDetails, panelID, busiFlag))
	if err != nil {
		return nil, err
	}
	var out service.CopyPanelDetails
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *PanelAdapter) SaveCanvas(request string) (string, error) {
	data, err := a.api.PostRaw(apiPanelSaveCanvasV2, request)
	if err != nil {
		return "", err
	}
	id, err := decodeString(data)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(id) == "" {
		return "", fmt.Errorf("save canvas failed: empty id, raw=%s", string(data))
	}
	return id, nil
}

func (a *PanelAdapter) SwitchLink(panelID string) error {
	_, err := a.api.PostRaw(fmt.Sprintf(apiPanelLinkSwitch, panelID), "{}")
	return err
}

func (a *PanelAdapter) GetLinkDetails(panelID string) (*service.PanelLinkModel, error) {
	data, err := a.api.Get(fmt.Sprintf(apiPanelLinkDetail, panelID))
	if err != nil {
		return nil, err
	}
	var out service.PanelLinkModel
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (a *PanelAdapter) EditLink(req service.EditPanelUuidRequest) error {
	_, err := a.api.PostJSON(apiPanelLinkEdit, req)
	return err
}

func (a *PanelAdapter) UpdatePanelName(req service.UpdatePanelNameRequest) error {
	_, err := a.api.PostJSON(apiUpdatePanelName, req)
	return err
}

func (a *PanelAdapter) UpdatePublishStatus(req service.UpdatePublishStatusRequest) error {
	return a.api.PostJSONExpectOK(apiUpdatePublishStatus, req)
}

func (a *PanelAdapter) DeletePanelFolder(folderID, busiFlag string) error {
	_, err := a.api.Delete(fmt.Sprintf(apiDeletePanelDir, folderID, busiFlag))
	return err
}

type DeptAdapter struct {
	api *DataEaseClient
}

func NewDeptAdapter(api *DataEaseClient) *DeptAdapter { return &DeptAdapter{api: api} }

func (a *DeptAdapter) ListOrgTree(_ service.OrgTreeRequest) ([]*service.OrgTreeModel, error) {
	data, err := a.api.PostRaw(apiOrgTree, `{"desc":true,"keyword":null}`)
	if err != nil {
		return nil, err
	}
	var out []*service.OrgTreeModel
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (a *DeptAdapter) CreateOrg(req service.CreateOrgRequest) (string, error) {
	data, err := a.api.PostJSON(apiOrgMake, req)
	if err != nil {
		return "", err
	}
	if len(data) == 0 || string(data) == "null" {
		return "", nil
	}
	return decodeString(data)
}

type ResourceAdapter struct {
	api *DataEaseClient
}

func NewResourceAdapter(api *DataEaseClient) *ResourceAdapter { return &ResourceAdapter{api: api} }

func (a *ResourceAdapter) Tree(req service.GetResourceTreeRequestV2) ([]*service.ResourceTreeModelV2, error) {
	path := apiPanelTreeV2
	if req.BusiFlag == "dataset" || req.BusiFlag == "datasource" {
		path = apiDatasetTree
	}
	data, err := a.api.PostJSON(path, req)
	if err != nil {
		return nil, err
	}
	var out []*service.ResourceTreeModelV2
	if err := decodeTo(data, &out); err != nil {
		return nil, err
	}
	return out, nil
}

type UserAdapter struct {
	api *DataEaseClient
}

func NewUserAdapter(api *DataEaseClient) *UserAdapter { return &UserAdapter{api: api} }

func (a *UserAdapter) SwitchOrg(orgID string) error {
	_, err := a.api.PostRaw(fmt.Sprintf(apiSwitchOrg, orgID), "")
	return err
}

type MySQLExecutor struct {
	db *sql.DB
}

func NewMySQLExecutor(dsn string) (*MySQLExecutor, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("mysql dsn is empty")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &MySQLExecutor{db: db}, nil
}

func (m *MySQLExecutor) QueryRootPath(query string) ([]service.PanelRootPathModel, error) {
	rows, err := m.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []service.PanelRootPathModel
	for rows.Next() {
		var rootPath sql.NullString
		if err := rows.Scan(&rootPath); err != nil {
			return nil, err
		}
		item := service.PanelRootPathModel{}
		if rootPath.Valid {
			item.RootPath = rootPath.String
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (m *MySQLExecutor) QueryString(query string) ([]service.StringValueModel, error) {
	rows, err := m.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []service.StringValueModel
	for rows.Next() {
		var value sql.NullString
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		item := service.StringValueModel{}
		if value.Valid {
			item.Value = value.String
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (m *MySQLExecutor) Update(query string) (int, error) {
	res, err := m.db.Exec(query)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

func (m *MySQLExecutor) Close() error {
	if m.db == nil {
		return nil
	}
	return m.db.Close()
}
