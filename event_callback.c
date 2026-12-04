// Dart NativeCallable.listener posts onto its owning isolate from any thread.
void huginn_notify_event(void *callback) {
    if (callback) ((void (*)(void))callback)();
}
