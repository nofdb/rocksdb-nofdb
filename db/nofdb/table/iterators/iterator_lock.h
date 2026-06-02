// Necessary at the moment...
// TODO: we do not want to lock on a iterator preferably.
// This is at the moment necessary because of a design flaw.
struct LockedIterator{
    port::Mutex mutex_;
    Iterator* it;
};