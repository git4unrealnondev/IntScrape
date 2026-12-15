use clap::{Parser, Subcommand, ValueEnum};

/// From: git4unrealnondev Das code sucks.
#[derive(Parser, Debug)]
#[clap(author, version, about)]
pub struct MainWrapper {
    #[command(subcommand)]
    pub a: Option<Test>,
}

#[derive(Debug, Parser)]
pub enum Test {
    /// Manages jobs in db.
    #[clap(subcommand)]
    Job(JobStruct),
    /// Searches the DB.
    #[clap(subcommand)]
    Search(SearchStruct),
    /// Tasks to perform with the program.
    #[clap(subcommand)]
    Tasks(TasksStruct),
}

#[derive(Subcommand, Debug)]
pub enum TasksStruct {
    /// Manages a CSV file.
    #[clap(subcommand)]
    Csv(CsvStruct),
    /// Database related tasks
    #[clap(subcommand)]
    Database(Database),
    /// Reimports a directory based on scraper.
    #[clap(subcommand)]
    Reimport(Reimport),
    /// Scraper related actions
    #[clap(subcommand)]
    Scraper(ScraperAction),

    /// Imports a file into the db.
    Import(Directory),
    /// Adds or updates a plugin's login (cookie / API key) credentials.
    Login(LoginArgs),
}

/// Type of job in db. Will be used to confirm what the scraping logic should work.
#[derive(Debug, Copy, Hash, Eq, PartialEq, Clone, ValueEnum)]
#[clap(rename_all = "kebab_case")]
pub enum DbJobType {
    /// Default recognises this as a param query.
    Params,
    /// Runs a plugin directly (don't use plz).
    Plugin,
    /// Signifies that this is a `FileUrl`.
    FileUrl,
    /// Something else sends to scraper.
    Scraper,
}

#[derive(Debug, Parser)]
pub enum ScraperAction {
    /// Tests a scraper
    Test(ScraperTest),
}

#[derive(Debug, Parser)]
pub struct ScraperTest {
    /// Scraper to call
    pub scraper: String,
    /// Action to call into a scraper
    pub action_type: DbJobType,
    /// Input to send to the scraper
    pub input: Option<String>,
}

/// `tasks login <site>`: prompts for the plugin's credentials (including
/// optional ones like session cookies or API keys) and stores them.
#[derive(Debug, Parser)]
pub struct LoginArgs {
    /// Plugin name or site alias (e.g. `furaffinity`, `FurAffinity`, `fa`).
    pub site: String,
    /// Overwrite credentials that are already stored.
    #[arg(long)]
    pub force: bool,
    /// Import session cookies from a Netscape-format cookies.txt file
    /// (curl/wget style) instead of prompting.
    #[arg(long, value_name = "PATH")]
    pub cookies: Option<String>,
}

#[derive(Debug, Parser)]
pub struct DirectoryLocation {
    pub location: String,
    pub site: String,
}
#[derive(Debug, Subcommand)]
pub enum CheckSourceUrlsEnum {
    /// Just print the suspected urls
    Print,
    /// Delete the bad suspect urls
    Delete,
}

#[derive(Debug, clap::Parser, Clone, Copy, ValueEnum)]
pub enum FileAction {
    ///Copies the file
    Copy,
    /// Moves the file into the db.
    Move,
    /// Hardlinks the file into the db
    HardLink,
}

#[derive(Debug, Parser)]
#[clap(rename_all = "kebab_case")]
pub struct Directory {
    #[clap(default_value = "copy", required = false, long)]
    pub file_action: FileAction,
    #[clap(num_args = 1..)]
    /// Location to search
    pub location: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum Reimport {
    DirectoryLocation(DirectoryLocation),
}

#[derive(Debug, Subcommand, PartialEq, Eq)]
pub enum CheckFilesEnum {
    /// Just print the missing files
    Print,
    /// Try and redownload missing files
    Redownload,
    /// Checks the storage locations of the files and fixes them
    StorageCheck,
    /// Checks storage files by filename without reading file contents
    StorageCheckFileName,
}

#[derive(Debug, Subcommand)]
pub enum Database {
    /// Imports tags, files, hashes, and relationships from another SQLite DB.
    DbSlurp(DbSlurp),
    #[clap(subcommand)]
    Remove(NamespaceInfo),
    #[clap(subcommand)]
    RemoveWhereNot(NamespaceInfo),
    /// Compresses the databases tag & relationships. Will add parent support soon.
    CompressDatabase,
    /// Full offline VACUUM: checkpoint-truncates and rewrites the database
    /// file, reclaiming freelist bloat. Run with the daemon stopped.
    Vacuum,
    /// Checks the in memory DB
    CheckInMemdb,
    /// Checks the consistency of the database
    ConsistencyCheck,
    /// Checks the files on the filesystem. Warning is hella slow uses multithreading
    /// to make this go faster but still...
    #[clap(subcommand)]
    CheckFiles(CheckFilesEnum),
    /// Backs up the database to a folder defined in settings.
    BackupDB,
    #[clap(subcommand)]
    /// Cleans up any source urls that may be bad
    CheckSourceUrls(CheckSourceUrlsEnum),
    /// Adds extensions to files in db.
    AddExtensions,
    /// Recaches the in-memory db.
    RecacheRoaring,
    /// Schedules recurring database backups through the standard job system.
    ScheduleBackup(ScheduleBackup),
    /// Schedules recurring hashing of missing file hashes.
    ScheduleHashMissing(ScheduleHashMissing),
}

#[derive(Debug, Parser)]
pub struct DbSlurp {
    /// SQLite database to import from.
    #[arg(long)]
    pub source: String,
}

#[derive(Debug, Parser)]
pub struct ScheduleBackup {
    /// Root folder for backups. Each backup is written to root/year/month/day/main.db.
    #[arg(long)]
    pub destination: String,
    /// First execution delay, such as `now`, `1h`, or `1d`.
    #[arg(long)]
    pub time: String,
    /// Recurrence interval in seconds.
    #[arg(long)]
    pub every: u64,
    /// Number of additional executions. Omit for unlimited recursion.
    #[arg(long)]
    pub count: Option<u64>,
}

#[derive(Debug, Parser)]
pub struct ScheduleHashMissing {
    /// First execution delay, such as `now`, `1h`, or `1d`.
    #[arg(long)]
    pub time: String,
    /// Recurrence interval in seconds.
    #[arg(long)]
    pub every: u64,
    /// Number of additional executions. Omit for unlimited recursion.
    #[arg(long)]
    pub count: Option<u64>,
}
/// Removes a namespace, tags & relationships from db.
#[derive(Debug, Subcommand)]
pub enum NamespaceInfo {
    /// A Namespace String to search for.
    NamespaceString(NamespaceString),
    /// A Namespace Id to search for.
    NamespaceId(NamespaceId),
}

#[derive(Debug, Parser)]
pub struct NamespaceString {
    /// Namespace String to search to remove.
    #[arg(exclusive = true, required = true)]
    pub namespace_string: String,
}

#[derive(Debug, Parser)]
pub struct NamespaceId {
    /// Namespace Id to remove.
    #[arg(exclusive = true, required = true)]
    pub namespace_id: u64,
}

#[derive(Debug, Subcommand)]
pub enum CsvStruct {
    /// Manages a CSV file.
    Csv,
}

#[derive(Subcommand, Debug)]
pub enum JobStruct {
    /// Adds a job to the system
    Add(JobAddStruct),
    /// Bulk adds jobs to the system
    AddBulk(JobBulkAddStruct),
    /// Removes a job from the system
    Remove(JobRemovalStruct),
}

/// Adds support for bulk adding jobs
#[derive(Debug, Parser)]
pub struct JobBulkAddStruct {
    /// Webite, Setup by nickname or by url base
    #[arg(exclusive = false, required = true)]
    pub site: String,
    /// Tag query for multiple items use " " and a space to seperate tags
    #[arg(exclusive = false, required = true)]
    pub query: String,
    /// Time, special time of now for running a job now.
    #[arg(exclusive = false, required = true)]
    pub time: String,
    /// Job type to run
    //#[arg(exclusive = false, required = true)]
    //pub jobtype: Option<shared_types::DbJobType>,
    /// Loops through all items have a , to seperate the items currently injects into
    /// the query parameter of the job using {inject} as the injection point
    // #[arg(value_delimiter = ',', exclusive = false, required = false)]
    // pub bulkadd: Vec<String>,
    #[clap(subcommand)]
    pub recursion: Option<DbJobRecreationClap>,
    #[arg(
        exclusive = false,
        required = true,
        num_args = 2,
        value_delimiter = ',',
        value_terminator = ";"
    )]
    #[arg(exclusive = false, required = false)]
    pub system_data: Option<Vec<String>>,
}

/// Manager on job type and logic
#[derive(Debug, Hash, Eq, PartialEq, Clone)]
pub struct DbJobsManagerClap {
    pub jobtype: DbJobType,
    pub recreation: Option<DbJobRecreationClap>,
    // #[arg(long)] pub additionaldata: Option<(Vec`<String>`, Vec`<String>`)>,
}

#[derive(Debug, Hash, Eq, PartialEq, Clone, Subcommand)]
pub enum DbJobRecreationClap {
    OnTagId(IdTimestamp),
    OnTagExist(TagClap),
    /// Spawns the job after processing
    AlwaysTime(Timestamp),
}

#[derive(Debug, Parser, Clone, Eq, PartialEq, Hash)]
pub struct IdTimestamp {
    #[arg(required = true, exclusive = true)]
    pub id: u64,
    #[arg(exclusive = false, required = true)]
    pub timestamp: Option<u64>,
}

#[derive(Debug, Parser, Clone, Eq, PartialEq, Hash)]
pub struct Timestamp {
    // Timestamp in seconds to start another job
    #[arg(exclusive = false, required = true)]
    pub timestamp: u64,
    /// Number of times to run a job
    #[arg(exclusive = false, required = false)]
    pub count: Option<u64>,
}

#[derive(Debug, Hash, Eq, PartialEq, Clone, Parser)]
pub struct TagClap {
    #[arg(exclusive = false, required = true)]
    pub name: String,
    #[arg(exclusive = false, required = true)]
    pub namespace: u64,
    #[arg(exclusive = false, required = true)]
    pub timestamp: Option<u64>,
}

/// Holder of job adding.
#[derive(Debug, Parser, Clone)]
pub struct JobAddStruct {
    /// Website, set up by nickname or by URL base. Use `db-slurp` or
    /// `SYSTEM_DB_SLURP` to schedule a database import; in that case this
    /// is the source SQLite database path.
    #[arg(exclusive = false, required = true)]
    pub site: String,
    /// Tag query for multiple items use " " and a space to seperate tags
    #[arg(exclusive = false, required = true)]
    pub query: String,
    /// Time, special time of now for running a job now.
    #[arg(exclusive = false, required = true)]
    pub time: String,
    /// Job type to run
    //#[arg(exclusive = false, required = false)]
    //pub jobtype: Option<shared_types::DbJobType>,
    #[arg(
        exclusive = false,
        required = false,
        value_delimiter = ',',
        value_terminator = ";",
        long = "system"
    )]
    pub system_data: Vec<String>,
    #[clap(subcommand)]
    pub recursion: Option<DbJobRecreationClap>,
}

/// Holder of job removal.
#[derive(Debug, Parser)]
pub struct JobRemovalStruct {
    /// Webite, Setup by nickname or by url base
    #[arg(exclusive = false, required = true)]
    pub site: String,
    /// Tag query for multiple items use " " and a space to seperate tags
    #[arg(exclusive = false, required = true)]
    pub query: String,
    /// Time, special time of now for running a job now.
    #[arg(exclusive = false, required = true)]
    pub time: String,
    /// TODO need to fix this later.
    #[arg(exclusive = false, required = true)]
    pub loops: String,
}

/// Search struct for parsing.
#[derive(Debug, Subcommand)]
pub enum SearchStruct {
    /// Searches By File ID.
    // #[arg(exclusive = true, required = false, long)]
    Fid(Id),
    /// Searches By Tag Id.
    // #[arg(exclusive = true, required = false, long)]
    Tid(Id),
    /// Searches By Tag name needs namespace.
    // #[arg(exclusive = true, required = false, long)]
    Tag(Tag),
    /// Searches By Hash.
    Hash(Hashy),
    /// Searches for parent relations with a tag
    Parent(Parent),
}

#[derive(Debug, Parser)]
pub struct Parent {
    #[arg(required = true, exclusive = false)]
    pub tag: String,
    #[arg(required = true, exclusive = false)]
    pub namespace: u64,
}

#[derive(Debug, Parser)]
pub struct Tag {
    #[arg(required = true, exclusive = false)]
    pub tag: String,
    #[arg(required = true, exclusive = false)]
    pub namespace: String,
}

#[derive(Debug, Parser, Clone, Eq, PartialEq, Hash)]
pub struct Id {
    #[arg(required = true, exclusive = true)]
    pub id: u64,
}

#[derive(Parser, Debug)]
pub struct Hashy {
    #[arg(required = true, exclusive = true)]
    pub hash: String,
}
