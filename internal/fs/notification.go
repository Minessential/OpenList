package fs

func (t *ServerDownloadTask) OnSucceeded() {
	defer t.setCallbackPending(false)
	t.NotifyTask("server_download", true)
}
func (t *ServerDownloadTask) OnFailed() {
	defer t.setCallbackPending(false)
	t.NotifyTask("server_download", false)
}
func (t *ArchiveDownloadTask) OnSucceeded() { t.NotifyTask("decompress", true) }
func (t *ArchiveDownloadTask) OnFailed()    { t.NotifyTask("decompress", false) }
func (t *SeedGenerateTask) OnSucceeded()    { t.NotifyTask("seed_generate", true) }
func (t *SeedGenerateTask) OnFailed()       { t.NotifyTask("seed_generate", false) }
