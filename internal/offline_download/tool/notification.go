package tool

func (t *DownloadTask) OnSucceeded() { t.NotifyTask("offline_download", true) }
func (t *DownloadTask) OnFailed()    { t.NotifyTask("offline_download", false) }
