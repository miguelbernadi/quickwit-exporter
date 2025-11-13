package exporter

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
)

func TestWriteRecordsToFile_SuccessWritesCompressedFile(t *testing.T) {
	// Given: Records to write
	records := generateRecords(5000)
	fs := afero.NewMemMapFs()

	// When: Writing to file
	err := WriteRecordsToFile(fs, "/output/test.jsonl.gz", records)

	// Then: Should create compressed file
	require.NoError(t, err)

	// File should exist
	exists, err := afero.Exists(fs, "/output/test.jsonl.gz")
	require.NoError(t, err)
	assert.True(t, exists, "output file should exist")

	// File should have data
	fileInfo, err := fs.Stat("/output/test.jsonl.gz")
	require.NoError(t, err)
	assert.Greater(t, fileInfo.Size(), int64(0), "file should not be empty")

	// Temp file should be cleaned up
	tmpExists, _ := afero.Exists(fs, "/output/test.jsonl.gz.tmp")
	assert.False(t, tmpExists, "temp file should be cleaned up")
}

func TestWriteRecordsToFile_ValidJSONLContent(t *testing.T) {
	// Given: Known records to write
	expectedRecords := []client.Record{
		{"id": 1, "message": "first"},
		{"id": 2, "message": "second"},
		{"id": 3, "message": "third"},
	}

	fs := afero.NewMemMapFs()

	// When: Writing to file
	err := WriteRecordsToFile(fs, "/output/test.jsonl.gz", expectedRecords)
	require.NoError(t, err)

	// Then: File should contain valid compressed JSONL
	file, err := fs.Open("/output/test.jsonl.gz")
	require.NoError(t, err)
	defer func() { _ = file.Close() }()

	gzReader, err := gzip.NewReader(file)
	require.NoError(t, err)
	defer func() { _ = gzReader.Close() }()

	// Read and verify each record
	decoder := json.NewDecoder(gzReader)
	for i, expected := range expectedRecords {
		var actual client.Record
		err := decoder.Decode(&actual)
		require.NoError(t, err, "should decode record %d", i)

		// JSON unmarshaling converts numbers to float64
		assert.Equal(t, float64(expected["id"].(int)), actual["id"])
		assert.Equal(t, expected["message"], actual["message"])
	}

	// Should be no more records
	var extra client.Record
	err = decoder.Decode(&extra)
	assert.Equal(t, io.EOF, err, "should have no extra records")
}

func TestWriteRecordsToFile_AtomicRename(t *testing.T) {
	// Given: Tracking filesystem
	fs := &trackingFs{
		Fs:          afero.NewMemMapFs(),
		filesCreate: make(map[string]bool),
		filesRename: make(map[string]string),
	}

	records := generateRecords(1000)

	// When: Writing to file
	err := WriteRecordsToFile(fs, "/output/test.jsonl.gz", records)
	require.NoError(t, err)

	// Then: Should use temp file pattern
	assert.True(t, fs.filesCreate["/output/test.jsonl.gz.tmp"], "should create temp file")
	assert.Equal(t, "/output/test.jsonl.gz", fs.filesRename["/output/test.jsonl.gz.tmp"],
		"should rename temp to final")

	// Temp file should not exist
	tmpExists, _ := afero.Exists(fs, "/output/test.jsonl.gz.tmp")
	assert.False(t, tmpExists, "temp file should be cleaned up")

	// Final file should exist
	finalExists, _ := afero.Exists(fs, "/output/test.jsonl.gz")
	assert.True(t, finalExists, "final file should exist")
}

// trackingFs wraps afero.Fs to track file operations
type trackingFs struct {
	afero.Fs
	filesCreate map[string]bool
	filesRename map[string]string
}

func (t *trackingFs) Create(name string) (afero.File, error) {
	t.filesCreate[name] = true
	return t.Fs.Create(name)
}

func (t *trackingFs) Rename(oldname, newname string) error {
	t.filesRename[oldname] = newname
	return t.Fs.Rename(oldname, newname)
}
