package dynamodb

import (
	"context"
	"errors"
	"testing"
	"time"

	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func groupMetaGetItemOutput(lock bool) *awsdynamodb.GetItemOutput {
	return groupMetaGetItemOutputWithChord(lock, false)
}

func groupMetaGetItemOutputWithChord(lock, chordTriggered bool) *awsdynamodb.GetItemOutput {
	return &awsdynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"GroupUUID":      &types.AttributeValueMemberS{Value: "testGroupUUID"},
			"Lock":           &types.AttributeValueMemberBOOL{Value: lock},
			"ChordTriggered": &types.AttributeValueMemberBOOL{Value: chordTriggered},
			"TaskUUIDs": &types.AttributeValueMemberL{
				Value: []types.AttributeValue{
					&types.AttributeValueMemberS{Value: "testTaskUUID1"},
				},
			},
		},
	}
}

func TestTriggerChordLockedGroupReturnsGetItemError(t *testing.T) {
	client := TestDynamoDBBackend.GetClient().(*TestDynamoDBClient)
	calls := 0
	client.GetItemOverride = func(ctx context.Context, input *awsdynamodb.GetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.GetItemOutput, error) {
		calls++
		if calls == 1 {
			return groupMetaGetItemOutput(true), nil
		}
		return nil, errors.New("dynamodb get item error")
	}
	defer func() { client.GetItemOverride = nil }()

	triggered, err := TestDynamoDBBackend.TriggerChord("testGroupUUID")
	require.Error(t, err)
	assert.False(t, triggered)
}

func TestTriggerChordLockedGroupTimesOut(t *testing.T) {
	originalTimeout := groupLockWaitTimeout
	groupLockWaitTimeout = 30 * time.Millisecond
	defer func() { groupLockWaitTimeout = originalTimeout }()

	client := TestDynamoDBBackend.GetClient().(*TestDynamoDBClient)
	client.GetItemOverride = func(ctx context.Context, input *awsdynamodb.GetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.GetItemOutput, error) {
		return groupMetaGetItemOutput(true), nil
	}
	defer func() { client.GetItemOverride = nil }()

	triggered, err := TestDynamoDBBackend.TriggerChord("testGroupUUID")
	require.Error(t, err)
	assert.False(t, triggered)
}

func TestTriggerChordWaitsUntilGroupUnlocked(t *testing.T) {
	client := TestDynamoDBBackend.GetClient().(*TestDynamoDBClient)
	calls := 0
	client.GetItemOverride = func(ctx context.Context, input *awsdynamodb.GetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.GetItemOutput, error) {
		calls++
		if calls == 1 {
			return groupMetaGetItemOutput(true), nil
		}
		return groupMetaGetItemOutput(false), nil
	}
	defer func() { client.GetItemOverride = nil }()

	triggered, err := TestDynamoDBBackend.TriggerChord("testGroupUUID")
	require.NoError(t, err)
	assert.True(t, triggered)
}

func TestTriggerChordDoesNotRetriggerWhenChordTriggeredWhileLocked(t *testing.T) {
	client := TestDynamoDBBackend.GetClient().(*TestDynamoDBClient)
	calls := 0
	client.GetItemOverride = func(ctx context.Context, input *awsdynamodb.GetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.GetItemOutput, error) {
		calls++
		if calls == 1 {
			return groupMetaGetItemOutputWithChord(true, false), nil
		}
		return groupMetaGetItemOutputWithChord(false, true), nil
	}
	updateCalled := false
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		updateCalled = true
		return &awsdynamodb.UpdateItemOutput{}, nil
	}
	defer func() {
		client.GetItemOverride = nil
		client.UpdateItemOverride = nil
	}()

	triggered, err := TestDynamoDBBackend.TriggerChord("testGroupUUID")
	require.NoError(t, err)
	assert.False(t, triggered)
	assert.False(t, updateCalled)
}
