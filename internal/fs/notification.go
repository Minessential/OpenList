package fs

import (
	"path"
	"path/filepath"

	"github.com/OpenListTeam/OpenList/v4/internal/task"
)

func (t *ServerDownloadTask) notificationDetails() task.NotificationDetails {
	r := t.runtimeState()
	r.Lock()
	defer r.Unlock()
	// SrcPath is an OpenList virtual path. Restored or synthetic tasks may
	// only have the storage path or the final local destination available.
	name := path.Base(t.SrcPath)
	if t.SrcPath == "" || name == "/" || name == "." {
		name = path.Base(t.SrcActualPath)
	}
	if name == "/" || name == "." {
		name = filepath.Base(t.DstLocalPath)
	}
	if name == "." || name == string(filepath.Separator) {
		name = ""
	}
	return task.NotificationDetails{FileName: name, TargetPath: t.DstLocalPath}
}

func (t *ServerDownloadTask) OnSucceeded() {
	defer t.setCallbackPending(false)
	t.NotifyTask("server_download", true, t.notificationDetails())
}
func (t *ServerDownloadTask) OnFailed() {
	defer t.setCallbackPending(false)
	t.NotifyTask("server_download", false, t.notificationDetails())
}
func (t *ArchiveDownloadTask) OnSucceeded() { t.NotifyTask("decompress", true) }
func (t *ArchiveDownloadTask) OnFailed()    { t.NotifyTask("decompress", false) }
func (t *SeedGenerateTask) OnSucceeded()    { t.NotifyTask("seed_generate", true) }
func (t *SeedGenerateTask) OnFailed()       { t.NotifyTask("seed_generate", false) }
