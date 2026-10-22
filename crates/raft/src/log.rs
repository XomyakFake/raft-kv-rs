use crate::types::{LogEntry, LogIndex, Term};

// запись с индексом i лежит в entries[i - 1]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
}

impl RaftLog {
    pub fn new(entries: Vec<LogEntry>) -> Self {
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry.index, i as LogIndex + 1, "log has a gap");
        }
        RaftLog { entries }
    }

    pub fn last_index(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(0, |e| e.term)
    }

    pub fn get(&self, index: LogIndex) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        self.entries.get(index as usize - 1)
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            // запись перед началом лога, с ней сравнивается prevLogIndex = 0
            return Some(0);
        }
        self.get(index).map(|e| e.term)
    }

    pub fn entries_from(&self, from: LogIndex, limit: usize) -> &[LogEntry] {
        let start = (from.max(1) as usize - 1).min(self.entries.len());
        let end = (start + limit).min(self.entries.len());
        &self.entries[start..end]
    }

    pub fn entries(&self) -> &[LogEntry] {
        &self.entries
    }

    pub fn append(&mut self, entry: LogEntry) {
        assert_eq!(entry.index, self.last_index() + 1, "log has a gap");
        self.entries.push(entry);
    }

    pub fn truncate_from(&mut self, from: LogIndex) {
        assert!(from >= 1);
        self.entries.truncate(from as usize - 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Payload;

    fn entry(term: Term, index: LogIndex) -> LogEntry {
        LogEntry {
            term,
            index,
            payload: Payload::Noop,
        }
    }

    #[test]
    fn empty_log() {
        let log = RaftLog::default();
        assert_eq!(log.last_index(), 0);
        assert_eq!(log.last_term(), 0);
        assert_eq!(log.term_at(0), Some(0));
        assert_eq!(log.term_at(1), None);
        assert!(log.get(0).is_none());
        assert!(log.entries_from(1, 10).is_empty());
    }

    #[test]
    fn append_and_read() {
        let mut log = RaftLog::default();
        log.append(entry(1, 1));
        log.append(entry(1, 2));
        log.append(entry(3, 3));
        assert_eq!(log.last_index(), 3);
        assert_eq!(log.last_term(), 3);
        assert_eq!(log.term_at(2), Some(1));
        assert_eq!(log.get(3), Some(&entry(3, 3)));
        assert_eq!(log.entries_from(2, 10), &[entry(1, 2), entry(3, 3)]);
        assert_eq!(log.entries_from(1, 2), &[entry(1, 1), entry(1, 2)]);
        assert!(log.entries_from(4, 10).is_empty());
    }

    #[test]
    fn truncate_removes_suffix() {
        let mut log = RaftLog::new(vec![entry(1, 1), entry(1, 2), entry(2, 3)]);
        log.truncate_from(2);
        assert_eq!(log.last_index(), 1);
        assert_eq!(log.term_at(2), None);
        log.append(entry(3, 2));
        assert_eq!(log.last_term(), 3);
    }

    #[test]
    #[should_panic(expected = "log has a gap")]
    fn append_with_gap_panics() {
        let mut log = RaftLog::default();
        log.append(entry(1, 2));
    }
}
