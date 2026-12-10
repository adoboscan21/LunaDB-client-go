package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func startRealLunaDBServer(t *testing.T) (port int, certPath string, rootPass, adminPass string) {
	t.Helper()

	serverSrcDir := os.Getenv("LUNADB_SERVER_DIR")
	if serverSrcDir == "" {
		candidate := filepath.Clean(filepath.Join("..", "LunaDB"))
		if info, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil && !info.IsDir() {
			serverSrcDir = candidate
		}
	}
	if serverSrcDir == "" {
		t.Skip("skipping real server integration test: ../LunaDB not found and LUNADB_SERVER_DIR not set")
	}

	workDir := t.TempDir()
	binPath := filepath.Join(workDir, "lunadb-server-test")
	buildCmd := exec.Command("go", "build", "-buildvcs=false", "-o", binPath, ".")
	buildCmd.Dir = serverSrcDir
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("failed building lunadb-server from %s: %v\n%s", serverSrcDir, err, string(out))
	}

	// Provision self-signed TLS certs in isolated temp workDir (never touches LunaDB repo).
	certDir := filepath.Join(workDir, "certificates")
	if err := os.MkdirAll(certDir, 0700); err != nil {
		t.Fatalf("MkdirAll certificates failed: %v", err)
	}
	priv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, _ := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	certPath = filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(certDir, "server.key")
	_ = os.WriteFile(certPath, certPEM, 0644)
	_ = os.WriteFile(keyPath, keyPEM, 0600)

	// Reserve a free loopback port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	port = ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	rootPass = "TestRootPass2026!"
	adminPass = "TestAdminPass2026!"

	srvCmd := exec.Command(binPath)
	srvCmd.Dir = workDir
	srvCmd.Env = append(os.Environ(),
		fmt.Sprintf("LUNADB_PORT=127.0.0.1:%d", port),
		"LUNADB_NUM_SHARDS=4",
		"LUNADB_WORKER_POOL_SIZE=32",
		"LUNADB_ROOT_PASSWORD="+rootPass,
		"LUNADB_ADMIN_PASSWORD="+adminPass,
		"LUNADB_LOG_LEVEL=warn",
	)
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("failed to start lunadb-server: %v", err)
	}
	t.Cleanup(func() {
		_ = srvCmd.Process.Kill()
		_ = srvCmd.Wait()
	})

	// Wait until TLS TCP listener accepts connections.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 150*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return port, certPath, rootPass, adminPass
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for lunadb-server on 127.0.0.1:%d", port)
	return 0, "", "", ""
}

func TestIntegrationAgainstRealLunaDBServer(t *testing.T) {
	port, certPath, rootPass, adminPass := startRealLunaDBServer(t)

	rootClient := NewClient(ClientOptions{
		Host:           "127.0.0.1",
		Port:           port,
		Username:       "root",
		Password:       rootPass,
		ServerCertPath: certPath,
		PoolSize:       4,
	})
	if err := rootClient.Connect(); err != nil {
		t.Fatalf("root Connect failed: %v", err)
	}
	defer rootClient.Close()

	adminClient := NewClient(ClientOptions{
		Host:           "127.0.0.1",
		Port:           port,
		Username:       "admin",
		Password:       adminPass,
		ServerCertPath: certPath,
		PoolSize:       4,
	})
	if err := adminClient.Connect(); err != nil {
		t.Fatalf("admin Connect failed: %v", err)
	}
	defer adminClient.Close()

	// 1. Collections & Indexes
	for _, col := range []string{"orders", "customers"} {
		if resp, err := adminClient.CollectionCreate(col); err != nil || !resp.OK() {
			t.Fatalf("CollectionCreate(%s) failed: resp=%v err=%v", col, resp, err)
		}
	}
	if resp, err := adminClient.CollectionIndexCreate("orders", "customer_id"); err != nil || !resp.OK() {
		t.Fatalf("CollectionIndexCreate failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionIndexCreate("orders", "snowflake"); err != nil || !resp.OK() {
		t.Fatalf("CollectionIndexCreate(snowflake) failed: resp=%v err=%v", resp, err)
	}
	idxs, err := adminClient.CollectionIndexList("orders")
	if err != nil || len(idxs) < 3 {
		t.Fatalf("CollectionIndexList failed: idxs=%v err=%v", idxs, err)
	}

	// 2. Exact int64 > 2^53 round-trip and MustNotExist semantics
	const bigID int64 = 9007199254740993 // 2^53 + 1
	if resp, err := adminClient.CollectionItemSet("customers", "cust-1", bson.M{"name": "Ada"}); err != nil || !resp.OK() {
		t.Fatalf("Set cust-1 failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionItemSet("orders", "ord-1", bson.M{
		"customer_id": "cust-1",
		"amount":      100,
		"status":      "pending",
		"snowflake":   bigID,
	}); err != nil || !resp.OK() {
		t.Fatalf("Set ord-1 failed: resp=%v err=%v", resp, err)
	}
	// Duplicate Set must fail logically (MustNotExist) without poisoning connection.
	if resp, err := adminClient.CollectionItemSet("orders", "ord-1", bson.M{"amount": 999}); err != nil || resp.OK() {
		t.Fatalf("expected logical duplicate error on Set, got resp=%v err=%v", resp, err)
	}

	// SetMany + UpdateMany (with FailedKeys) + DeleteMany
	if resp, err := adminClient.CollectionItemSetMany("orders", []any{
		bson.M{"_id": "ord-2", "customer_id": "cust-1", "amount": 250, "status": "pending", "snowflake": bigID + 1},
		bson.M{"_id": "ord-3", "customer_id": "cust-1", "amount": 50, "status": "cancelled", "snowflake": bigID + 2},
	}); err != nil || !resp.OK() {
		t.Fatalf("SetMany failed: resp=%v err=%v", resp, err)
	}

	updManyResp, err := adminClient.CollectionItemUpdateMany("orders", []any{
		UpdateManyItem{ID: "ord-2", Patch: bson.M{"amount": 300}},
		UpdateManyItem{ID: "ord-missing", Patch: bson.M{"amount": 1}},
	})
	if err != nil || !updManyResp.OK() {
		t.Fatalf("UpdateMany failed: resp=%v err=%v", updManyResp, err)
	}
	failed, err := updManyResp.FailedKeys()
	if err != nil || len(failed) != 1 || failed[0] != "ord-missing" {
		t.Fatalf("expected failed_keys=[ord-missing], got (%v, %v)", failed, err)
	}

	// 3. Query: int64 > 2^53 lookup, 1-to-N Lookups, Count(), Aggregations, EXPLAIN
	qBigResp, err := adminClient.CollectionQuery("orders", Query{
		Filter: map[string]any{"field": "snowflake", "op": "=", "value": bigID},
	})
	if err != nil || !qBigResp.OK() {
		t.Fatalf("Query snowflake failed: resp=%v err=%v", qBigResp, err)
	}
	var bigDocs []bson.M
	if err := qBigResp.UnmarshalResults(&bigDocs); err != nil || len(bigDocs) != 1 || bigDocs[0]["snowflake"] != bigID {
		t.Fatalf("expected exact int64 %d, got docs=%v err=%v", bigID, bigDocs, err)
	}

	// 1-to-N lookup: customers -> orders (array of 3 orders)
	joinResp, err := adminClient.CollectionQuery("customers", Query{
		Filter: map[string]any{"field": "_id", "op": "=", "value": "cust-1"},
		Lookups: []LookupClause{
			{FromCollection: "orders", LocalField: "_id", ForeignField: "customer_id", As: "orders"},
		},
	})
	if err != nil || !joinResp.OK() {
		t.Fatalf("Lookup query failed: resp=%v err=%v", joinResp, err)
	}
	var joined []bson.M
	if err := joinResp.UnmarshalResults(&joined); err != nil || len(joined) != 1 {
		t.Fatalf("UnmarshalResults joined failed: %v %v", joined, err)
	}
	ordersArr, ok := joined[0]["orders"].(bson.A)
	if !ok || len(ordersArr) != 3 {
		t.Fatalf("expected 1-to-N array of 3 orders, got %T (%v)", joined[0]["orders"], joined[0]["orders"])
	}

	// COUNT(*)
	countResp, err := adminClient.CollectionQuery("orders", Query{Count: true})
	if err != nil || !countResp.OK() {
		t.Fatalf("Count query failed: resp=%v err=%v", countResp, err)
	}
	total, err := countResp.Count()
	if err != nil || total != 3 {
		t.Fatalf("expected Count()=3, got (%d, %v)", total, err)
	}

	// EXPLAIN
	expResp, err := adminClient.CollectionQuery("orders", Query{
		Explain: true,
		GroupBy: []string{"status"},
		Aggregations: map[string]any{
			"sum_amt": Aggregation{Func: "sum", Field: "amount"},
		},
	})
	if err != nil || !expResp.OK() {
		t.Fatalf("EXPLAIN failed: resp=%v err=%v", expResp, err)
	}
	var expDocs []bson.M
	if err := expResp.UnmarshalResults(&expDocs); err != nil || len(expDocs) != 1 || expDocs[0]["scan_type"] == "" {
		t.Fatalf("unexpected EXPLAIN output: %v err=%v", expDocs, err)
	}

	// 4. Tx with Read-Your-Own-Writes + Logical Error Symmetry + Commit
	tx, err := adminClient.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if resp, err := tx.CollectionItemSet("orders", "ord-tx", bson.M{"customer_id": "cust-1", "amount": 77}); err != nil || !resp.OK() {
		t.Fatalf("Tx Set failed: resp=%v err=%v", resp, err)
	}
	// Logical NOT_FOUND inside Tx must NOT break the Tx.
	missingGet, err := tx.CollectionItemGet("orders", "does-not-exist")
	if err != nil || missingGet.Found() {
		t.Fatalf("expected Tx.Get missing -> not found, got found=%v err=%v", missingGet.Found(), err)
	}
	// Read-Your-Own-Writes sees uncommitted ord-tx!
	rywGet, err := tx.CollectionItemGet("orders", "ord-tx")
	if err != nil || !rywGet.Found() {
		t.Fatalf("expected RYW to find uncommitted ord-tx, got found=%v err=%v", rywGet.Found(), err)
	}
	if resp, err := tx.Commit(); err != nil || !resp.OK() {
		t.Fatalf("Tx Commit failed: resp=%v err=%v", resp, err)
	}

	// 4b. Tx Rollback + Update / Delete / UpdateWhere / DeleteWhere / DeleteMany / IndexDelete
	txRB, err := adminClient.Begin()
	if err != nil {
		t.Fatalf("Begin rollback tx failed: %v", err)
	}
	if resp, err := txRB.CollectionItemSet("orders", "ord-rb", bson.M{"amount": 1}); err != nil || !resp.OK() {
		t.Fatalf("TxRB Set failed: resp=%v err=%v", resp, err)
	}
	if resp, err := txRB.CollectionItemUpdate("orders", "ord-rb", bson.M{"amount": 2}); err != nil || !resp.OK() {
		t.Fatalf("TxRB Update failed: resp=%v err=%v", resp, err)
	}
	if resp, err := txRB.Rollback(); err != nil || !resp.OK() {
		t.Fatalf("TxRB Rollback failed: resp=%v err=%v", resp, err)
	}
	if rbGet, err := adminClient.CollectionItemGet("orders", "ord-rb"); err != nil || rbGet.Found() {
		t.Fatalf("expected rolled back ord-rb absent, got found=%v err=%v", rbGet.Found(), err)
	}

	// Stateless Update, UpdateWhere, DeleteWhere, Delete, DeleteMany
	if resp, err := adminClient.CollectionItemUpdate("orders", "ord-1", bson.M{"amount": 111}); err != nil || !resp.OK() {
		t.Fatalf("Update ord-1 failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionUpdateWhere(
		"orders",
		Query{Filter: map[string]any{"field": "status", "op": "=", "value": "pending"}},
		bson.M{"status": "processed"},
	); err != nil || !resp.OK() {
		t.Fatalf("UpdateWhere failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionDeleteWhere(
		"orders",
		Query{Filter: map[string]any{"field": "status", "op": "=", "value": "cancelled"}},
	); err != nil || !resp.OK() {
		t.Fatalf("DeleteWhere failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionItemSetMany("orders", []any{
		bson.M{"_id": "del-1", "x": 1},
		bson.M{"_id": "del-2", "x": 2},
		bson.M{"_id": "del-3", "x": 3},
	}); err != nil || !resp.OK() {
		t.Fatalf("SetMany for delete failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionItemDelete("orders", "del-1"); err != nil || !resp.OK() {
		t.Fatalf("Delete del-1 failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionItemDeleteMany("orders", []string{"del-2", "del-3"}); err != nil || !resp.OK() {
		t.Fatalf("DeleteMany failed: resp=%v err=%v", resp, err)
	}

	// 5. Root-only admin commands: CollectionItemList, UserCreate/Update/Password/Delete + Session revocation, Backup & Restore
	itemListResp, err := rootClient.CollectionItemList("orders")
	if err != nil || !itemListResp.OK() {
		t.Fatalf("root CollectionItemList failed: resp=%v err=%v", itemListResp, err)
	}
	var allOrders []bson.M
	if err := itemListResp.UnmarshalResults(&allOrders); err != nil || len(allOrders) != 3 {
		t.Fatalf("expected 3 items in CollectionItemList, got len=%d err=%v", len(allOrders), err)
	}

	if resp, err := rootClient.UserCreate("temp_go", "TempPass123!", map[string]string{"orders": "read"}); err != nil || !resp.OK() {
		t.Fatalf("UserCreate failed: resp=%v err=%v", resp, err)
	}
	tempClient := NewClient(ClientOptions{
		Host:           "127.0.0.1",
		Port:           port,
		Username:       "temp_go",
		Password:       "TempPass123!",
		ServerCertPath: certPath,
		PoolSize:       1,
	})
	if err := tempClient.Connect(); err != nil {
		t.Fatalf("tempClient Connect failed: %v", err)
	}
	defer tempClient.Close()

	if resp, err := rootClient.UserUpdate("temp_go", map[string]string{"orders": "write"}); err != nil || !resp.OK() {
		t.Fatalf("UserUpdate failed: resp=%v err=%v", resp, err)
	}
	if resp, err := rootClient.ChangeUserPassword("temp_go", "RotatedPass456!"); err != nil || !resp.OK() {
		t.Fatalf("ChangeUserPassword failed: resp=%v err=%v", resp, err)
	}
	if resp, err := rootClient.UserDelete("temp_go"); err != nil || !resp.OK() {
		t.Fatalf("UserDelete failed: resp=%v err=%v", resp, err)
	}

	// Active tempClient session must receive UNAUTHORIZED (session invalidated).
	if _, err := tempClient.CollectionList(); err == nil || !strings.Contains(err.Error(), "UNAUTHORIZED") {
		t.Fatalf("expected UNAUTHORIZED after user deletion, got %v", err)
	}

	// Backup -> mutate -> Restore -> verify state reverted
	bkResp, err := rootClient.Backup()
	if err != nil || !bkResp.OK() {
		t.Fatalf("Backup failed: resp=%v err=%v", bkResp, err)
	}
	re := regexp.MustCompile(`'([^']+\.db)'`)
	matches := re.FindStringSubmatch(bkResp.Message)
	if len(matches) != 2 {
		t.Fatalf("could not parse backup filename from message: %q", bkResp.Message)
	}
	backupFile := matches[1]

	if resp, err := adminClient.CollectionItemSet("orders", "ord-post-backup", bson.M{"amount": 1}); err != nil || !resp.OK() {
		t.Fatalf("post-backup Set failed: resp=%v err=%v", resp, err)
	}
	if resp, err := rootClient.Restore(backupFile); err != nil || !resp.OK() {
		t.Fatalf("Restore(%s) failed: resp=%v err=%v", backupFile, resp, err)
	}
	postGet, err := adminClient.CollectionItemGet("orders", "ord-post-backup")
	if err != nil || postGet.Found() {
		t.Fatalf("expected ord-post-backup absent after Restore, got found=%v err=%v", postGet.Found(), err)
	}

	// 6. Drop secondary index and drop collections cleanly
	if resp, err := adminClient.CollectionIndexDelete("orders", "snowflake"); err != nil || !resp.OK() {
		t.Fatalf("CollectionIndexDelete failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionDelete("orders"); err != nil || !resp.OK() {
		t.Fatalf("CollectionDelete(orders) failed: resp=%v err=%v", resp, err)
	}
	if resp, err := adminClient.CollectionDelete("customers"); err != nil || !resp.OK() {
		t.Fatalf("CollectionDelete(customers) failed: resp=%v err=%v", resp, err)
	}
}
