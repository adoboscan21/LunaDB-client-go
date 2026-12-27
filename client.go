package client

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
)

// =========================================================================
// COLLECTION & INDEX MANAGEMENT
// =========================================================================

// CollectionCreate creates a new collection across all shards.
func (c *Client) CollectionCreate(name string) (*CommandResponse, error) {
	return c.CollectionCreateContext(context.Background(), name)
}

// CollectionCreateContext creates a new collection respecting ctx.
func (c *Client) CollectionCreateContext(ctx context.Context, name string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionCreate, func(fb *frameBuilder) error {
		return fb.writeString(name)
	})
}

// CollectionDelete deletes a collection and all of its secondary indexes.
func (c *Client) CollectionDelete(name string) (*CommandResponse, error) {
	return c.CollectionDeleteContext(context.Background(), name)
}

// CollectionDeleteContext deletes a collection respecting ctx.
func (c *Client) CollectionDeleteContext(ctx context.Context, name string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionDelete, func(fb *frameBuilder) error {
		return fb.writeString(name)
	})
}

// CollectionList lists all user collections accessible to the authenticated user.
func (c *Client) CollectionList() ([]string, error) {
	return c.CollectionListContext(context.Background())
}

// CollectionListContext lists all accessible user collections respecting ctx.
func (c *Client) CollectionListContext(ctx context.Context) ([]string, error) {
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionList, nil)
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, fmt.Errorf("failed to list collections: %w", resp.Err())
	}
	var wrapper struct {
		List []string `bson:"list"`
	}
	if err := resp.BSON(&wrapper); err != nil {
		return nil, fmt.Errorf("bson parse error: %w", err)
	}
	if wrapper.List == nil {
		return []string{}, nil
	}
	return wrapper.List, nil
}

// CollectionIndexCreate creates and backfills an on-disk B-Tree secondary index on fieldName.
func (c *Client) CollectionIndexCreate(collectionName, fieldName string) (*CommandResponse, error) {
	return c.CollectionIndexCreateContext(context.Background(), collectionName, fieldName)
}

// CollectionIndexCreateContext creates and backfills a secondary index respecting ctx via cmdIndexCreateEx (opcode 29).
func (c *Client) CollectionIndexCreateContext(ctx context.Context, collectionName, fieldName string) (*CommandResponse, error) {
	return c.CollectionIndexCreateExContext(ctx, collectionName, IndexSpec{
		Name:   fieldName,
		Fields: []IndexFieldSpec{{Field: fieldName, Direction: "asc"}},
	})
}

// CollectionIndexDelete drops a secondary index from the collection.
func (c *Client) CollectionIndexDelete(collectionName, fieldName string) (*CommandResponse, error) {
	return c.CollectionIndexDeleteContext(context.Background(), collectionName, fieldName)
}

// CollectionIndexDeleteContext drops a secondary index respecting ctx.
func (c *Client) CollectionIndexDeleteContext(ctx context.Context, collectionName, fieldName string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionIndexDelete, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(fieldName)
	})
}

// CollectionIndexList lists all indexed fields on a collection.
func (c *Client) CollectionIndexList(collectionName string) ([]string, error) {
	return c.CollectionIndexListContext(context.Background(), collectionName)
}

// CollectionIndexListContext lists all indexed fields on a collection respecting ctx.
func (c *Client) CollectionIndexListContext(ctx context.Context, collectionName string) ([]string, error) {
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionIndexList, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, fmt.Errorf("list indexes failed: %w", resp.Err())
	}
	var wrapper struct {
		List []string `bson:"list"`
	}
	if err := resp.BSON(&wrapper); err != nil {
		return nil, fmt.Errorf("bson parse error: %w", err)
	}
	if wrapper.List == nil {
		return []string{}, nil
	}
	return wrapper.List, nil
}

// =========================================================================
// COLLECTION ITEM OPERATIONS & QUERYING
// =========================================================================

// CollectionItemSet inserts a new document atomically (MustNotExist).
// Pass key == "" to have the server auto-generate a UUID.
func (c *Client) CollectionItemSet(collectionName, key string, value any) (*CommandResponse, error) {
	return c.CollectionItemSetContext(context.Background(), collectionName, key, value)
}

// CollectionItemSetContext inserts a new document atomically respecting ctx.
func (c *Client) CollectionItemSetContext(ctx context.Context, collectionName, key string, value any) (*CommandResponse, error) {
	valueBytes, err := bson.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionItemSet, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeString(key); err != nil {
			return err
		}
		return fb.writeBytes(valueBytes)
	})
	if err != nil {
		return nil, err
	}
	unwrapSetResponse(resp)
	return resp, nil
}

// CollectionItemSetMany inserts multiple documents in a single sharded batch.
func (c *Client) CollectionItemSetMany(collectionName string, items []any) (*CommandResponse, error) {
	return c.CollectionItemSetManyContext(context.Background(), collectionName, items)
}

// CollectionItemSetManyContext inserts multiple documents respecting ctx.
func (c *Client) CollectionItemSetManyContext(ctx context.Context, collectionName string, items []any) (*CommandResponse, error) {
	itemsBytes, err := bson.Marshal(bson.M{"array": items})
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdCollectionItemSetMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(itemsBytes)
	})
}

// CollectionItemUpdate partially patches an existing document atomically.
func (c *Client) CollectionItemUpdate(collectionName, key string, patchValue any) (*CommandResponse, error) {
	return c.CollectionItemUpdateContext(context.Background(), collectionName, key, patchValue)
}

// CollectionItemUpdateContext partially patches an existing document respecting ctx via cmdCollectionItemMutate (opcode 38).
func (c *Client) CollectionItemUpdateContext(ctx context.Context, collectionName, key string, patchValue any) (*CommandResponse, error) {
	upd, err := normalizePatchToMutateUpdate(patchValue)
	if err != nil {
		return nil, err
	}
	reqBytes, err := encodeMutateRequestBSON(upd, MutateOptions{ReturnDocument: "after"})
	if err != nil {
		return nil, err
	}
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionItemMutate, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeString(key); err != nil {
			return err
		}
		return fb.writeBytes(reqBytes)
	})
	if err != nil {
		return nil, err
	}
	return unwrapUpdateMutateResponse(resp), nil
}

// CollectionItemUpdateMany partially patches multiple documents in a single batch.
// Each item should serialize with "_id" and "patch" fields (see UpdateManyItem).
func (c *Client) CollectionItemUpdateMany(collectionName string, items []any) (*CommandResponse, error) {
	return c.CollectionItemUpdateManyContext(context.Background(), collectionName, items)
}

// CollectionItemUpdateManyContext partially patches multiple documents respecting ctx.
func (c *Client) CollectionItemUpdateManyContext(ctx context.Context, collectionName string, items []any) (*CommandResponse, error) {
	itemsBytes, err := bson.Marshal(bson.M{"array": items})
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdCollectionItemUpdateMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(itemsBytes)
	})
}

// CollectionItemGet retrieves a single document by key.
func (c *Client) CollectionItemGet(collectionName, key string) (*GetResult, error) {
	return c.CollectionItemGetContext(context.Background(), collectionName, key)
}

// CollectionItemGetContext retrieves a single document by key respecting ctx.
func (c *Client) CollectionItemGetContext(ctx context.Context, collectionName, key string) (*GetResult, error) {
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionItemGet, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(key)
	})
	if err != nil {
		return nil, err
	}
	return &GetResult{CommandResponse: resp}, nil
}

// CollectionItemGetMany batch-fetches up to MaxMGetKeys documents over a single server snapshot.
func (c *Client) CollectionItemGetMany(collectionName string, keys []string) (*MGetResult, error) {
	return c.CollectionItemGetManyContext(context.Background(), collectionName, keys)
}

// CollectionItemGetManyContext batch-fetches multiple documents respecting ctx.
func (c *Client) CollectionItemGetManyContext(ctx context.Context, collectionName string, keys []string) (*MGetResult, error) {
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionItemGetMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeMGetKeysSlice(keys)
	})
	if err != nil {
		return nil, err
	}
	return decodeMGetResponse(resp)
}

// CollectionItemDelete deletes a single document by key.
func (c *Client) CollectionItemDelete(collectionName, key string) (*CommandResponse, error) {
	return c.CollectionItemDeleteContext(context.Background(), collectionName, key)
}

// CollectionItemDeleteContext deletes a single document by key respecting ctx.
func (c *Client) CollectionItemDeleteContext(ctx context.Context, collectionName, key string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionItemDelete, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(key)
	})
}

// CollectionItemDeleteMany deletes up to 100,000 keys in a single batch.
func (c *Client) CollectionItemDeleteMany(collectionName string, keys []string) (*CommandResponse, error) {
	return c.CollectionItemDeleteManyContext(context.Background(), collectionName, keys)
}

// CollectionItemDeleteManyContext deletes multiple keys respecting ctx.
func (c *Client) CollectionItemDeleteManyContext(ctx context.Context, collectionName string, keys []string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionItemDeleteMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeKeysSlice(keys)
	})
}

// CollectionItemList retrieves all items in a collection (root only).
// Use resp.UnmarshalResults(&docs) to decode the returned documents.
func (c *Client) CollectionItemList(collectionName string) (*CommandResponse, error) {
	return c.CollectionItemListContext(context.Background(), collectionName)
}

// CollectionItemListContext retrieves all items in a collection (root only) respecting ctx.
func (c *Client) CollectionItemListContext(ctx context.Context, collectionName string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCollectionItemList, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
}

// CollectionQuery executes a structured query (filters, ordering, aggregations, lookups, explain).
func (c *Client) CollectionQuery(collectionName string, query Query) (*CommandResponse, error) {
	return c.CollectionQueryContext(context.Background(), collectionName, query)
}

// CollectionQueryContext executes a structured query respecting ctx.
func (c *Client) CollectionQueryContext(ctx context.Context, collectionName string, query Query) (*CommandResponse, error) {
	if query.ReadPreference == "" && c != nil && c.readPreference != "" && c.readPreference != ReadPrimary {
		query.ReadPreference = c.readPreference
	}
	if query.ReadPreference == ReadSecondaryPreferred && query.MinLSN == 0 && c != nil {
		if lsn := c.SessionLSN(); lsn > 0 {
			query.MinLSN = lsn
		}
	}
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdCollectionQuery, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(queryBytes)
	})
}

// CollectionUpdateWhere updates all documents matching query server-side in bounded chunks.
func (c *Client) CollectionUpdateWhere(collectionName string, query Query, patch any) (*CommandResponse, error) {
	return c.CollectionUpdateWhereContext(context.Background(), collectionName, query, patch)
}

// CollectionUpdateWhereContext updates matching documents server-side respecting ctx.
func (c *Client) CollectionUpdateWhereContext(ctx context.Context, collectionName string, query Query, patch any) (*CommandResponse, error) {
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	patchBytes, err := bson.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("bson marshal patch error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdCollectionUpdateWhere, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeBytes(queryBytes); err != nil {
			return err
		}
		return fb.writeBytes(patchBytes)
	})
}

// CollectionDeleteWhere deletes all documents matching query server-side in bounded chunks.
func (c *Client) CollectionDeleteWhere(collectionName string, query Query) (*CommandResponse, error) {
	return c.CollectionDeleteWhereContext(context.Background(), collectionName, query)
}

// CollectionDeleteWhereContext deletes matching documents server-side respecting ctx.
func (c *Client) CollectionDeleteWhereContext(ctx context.Context, collectionName string, query Query) (*CommandResponse, error) {
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdCollectionDeleteWhere, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(queryBytes)
	})
}

// =========================================================================
// USER MANAGEMENT & ADMIN COMMANDS
// =========================================================================

// ChangeUserPassword updates targetUsername's password (root only).
func (c *Client) ChangeUserPassword(targetUsername, newPassword string) (*CommandResponse, error) {
	return c.ChangeUserPasswordContext(context.Background(), targetUsername, newPassword)
}

// ChangeUserPasswordContext updates targetUsername's password (root only) respecting ctx.
func (c *Client) ChangeUserPasswordContext(ctx context.Context, targetUsername, newPassword string) (*CommandResponse, error) {
	if len([]byte(newPassword)) > MaxBcryptPasswordBytes {
		return nil, fmt.Errorf("%w: password exceeds %d bytes", ErrInvalidCredentials, MaxBcryptPasswordBytes)
	}
	return c.executeBuiltFrame(ctx, cmdChangeUserPassword, func(fb *frameBuilder) error {
		if err := fb.writeAuthString(targetUsername, "target username"); err != nil {
			return err
		}
		return fb.writeAuthString(newPassword, "new password")
	})
}

// UserCreate creates a new RBAC user with the specified collection permissions ("read" or "write").
// Requires root or explicit "_system": "write" permission.
func (c *Client) UserCreate(username, password string, permissions map[string]string) (*CommandResponse, error) {
	return c.UserCreateContext(context.Background(), username, password, permissions)
}

// UserCreateContext creates a new RBAC user respecting ctx.
func (c *Client) UserCreateContext(ctx context.Context, username, password string, permissions map[string]string) (*CommandResponse, error) {
	if len([]byte(password)) > MaxBcryptPasswordBytes {
		return nil, fmt.Errorf("%w: password exceeds %d bytes", ErrInvalidCredentials, MaxBcryptPasswordBytes)
	}
	if permissions == nil {
		permissions = map[string]string{}
	}
	permsBytes, err := bson.Marshal(permissions)
	if err != nil {
		return nil, fmt.Errorf("bson marshal permissions error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdUserCreate, func(fb *frameBuilder) error {
		if err := fb.writeAuthString(username, "username"); err != nil {
			return err
		}
		if err := fb.writeAuthString(password, "password"); err != nil {
			return err
		}
		return fb.writeBytes(permsBytes)
	})
}

// UserUpdate replaces a non-root user's RBAC permissions map.
func (c *Client) UserUpdate(username string, permissions map[string]string) (*CommandResponse, error) {
	return c.UserUpdateContext(context.Background(), username, permissions)
}

// UserUpdateContext replaces a non-root user's RBAC permissions map respecting ctx.
func (c *Client) UserUpdateContext(ctx context.Context, username string, permissions map[string]string) (*CommandResponse, error) {
	if permissions == nil {
		permissions = map[string]string{}
	}
	permsBytes, err := bson.Marshal(permissions)
	if err != nil {
		return nil, fmt.Errorf("bson marshal permissions error: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdUserUpdate, func(fb *frameBuilder) error {
		if err := fb.writeAuthString(username, "username"); err != nil {
			return err
		}
		return fb.writeBytes(permsBytes)
	})
}

// UserDelete permanently deletes a non-root user and invalidates their active sessions.
func (c *Client) UserDelete(username string) (*CommandResponse, error) {
	return c.UserDeleteContext(context.Background(), username)
}

// UserDeleteContext permanently deletes a non-root user respecting ctx.
func (c *Client) UserDeleteContext(ctx context.Context, username string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdUserDelete, func(fb *frameBuilder) error {
		return fb.writeAuthString(username, "username")
	})
}

// Backup triggers an online non-blocking .tar.zst hot backup on the server (root only).
func (c *Client) Backup() (*CommandResponse, error) {
	return c.BackupContext(context.Background())
}

// BackupContext triggers an online non-blocking .tar.zst hot backup (root only) respecting ctx.
func (c *Client) BackupContext(ctx context.Context) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdBackup, nil)
}

// Restore restores the database from a backup filename inside the server's backups directory (root only).
func (c *Client) Restore(backupName string) (*CommandResponse, error) {
	return c.RestoreContext(context.Background(), backupName)
}

// RestoreContext restores the database from a backup filename (root only) respecting ctx.
func (c *Client) RestoreContext(ctx context.Context, backupName string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdRestore, func(fb *frameBuilder) error {
		return fb.writeString(backupName)
	})
}
