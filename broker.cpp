#include <fcntl.h>
#include <sqlite3.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>
#include <vector>

using namespace std;
using Args = vector<string>;
using Rows = vector<Args>;
sqlite3* db;
mutex gate;

// Bind every untrusted value. A statement stays alive until the last row is copied.
Rows sql(const char* query, Args args = {}) {
    sqlite3_stmt* s = nullptr;
    if (sqlite3_prepare_v2(db, query, -1, &s, nullptr) != SQLITE_OK)
        throw runtime_error(sqlite3_errmsg(db));
    struct Cleanup { sqlite3_stmt* stmt; ~Cleanup(){ sqlite3_finalize(stmt); } } cleanup{s};
    int i = 0;
    for (auto& a : args)
        if (sqlite3_bind_text(s, ++i, a.c_str(), -1, SQLITE_STATIC) != SQLITE_OK)
            throw runtime_error("bind");
    Rows rows;
    int rc;
    while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
        rows.emplace_back();
        for (int j = 0; j < sqlite3_column_count(s); ++j) {
            auto p = sqlite3_column_text(s,j);
            rows.back().emplace_back(p ? reinterpret_cast<const char*>(p) : "");
        }
    }
    if (rc != SQLITE_DONE) throw runtime_error(sqlite3_errmsg(db));
    return rows;
}

void setup() {
    if (sql("PRAGMA journal_mode=WAL")[0][0] != "wal") throw runtime_error("WAL");
    sql("PRAGMA synchronous=FULL");
    sql("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, topic TEXT, key TEXT, body TEXT, due INTEGER, UNIQUE(topic,key))");
    sql("CREATE TABLE IF NOT EXISTS subs(topic TEXT, grp TEXT, PRIMARY KEY(topic,grp))");
    sql("CREATE TABLE IF NOT EXISTS delivery(grp TEXT, id INTEGER, ready INTEGER, tries INTEGER DEFAULT 0, token TEXT DEFAULT '', state TEXT DEFAULT 'pending', PRIMARY KEY(grp,id))");
    sql("CREATE INDEX IF NOT EXISTS schedule ON delivery(grp,state,ready,id)");
    sql("CREATE INDEX IF NOT EXISTS by_message ON delivery(id,state,ready)");
    sql("CREATE INDEX IF NOT EXISTS by_topic ON events(topic,id)");
    sql("CREATE INDEX IF NOT EXISTS expired ON delivery(grp,ready) WHERE state='pending' AND tries>=3");
}

bool number(const string& s) {
    return s.size() <= 15 && s.find_first_not_of("0123456789") == string::npos;
}
string dispatch(const Args& a) {
    using namespace chrono;
    auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    string ts = to_string(now);
    auto& op = a[0];
    auto& topic = a[1];
    auto& group = a[2];
    // Explicit retention only. Keep the high-water ID to prevent SQLite rowid reuse.
    if (op == "TRIM" && a.size()==3 && number(a[2]) && stoll(a[2])>0) {
        string cutoff=to_string(now-stoll(a[2]));
        sql("CREATE TEMP TABLE IF NOT EXISTS victims(id INTEGER PRIMARY KEY)");
        sql("DELETE FROM victims");
        sql("INSERT INTO victims SELECT e.id FROM events e WHERE topic=? "
            "AND e.id < (SELECT max(id) FROM events) "
            "AND EXISTS(SELECT 1 FROM delivery d WHERE d.id=e.id) "
            "AND NOT EXISTS(SELECT 1 FROM delivery d WHERE d.id=e.id AND "
            "(state!='done' OR ready>=?)) ORDER BY e.id LIMIT 512", {topic,cutoff});
        sql("DELETE FROM delivery WHERE id IN (SELECT id FROM victims)");
        sql("DELETE FROM events WHERE id IN (SELECT id FROM victims)");
        return "OK "+to_string(sqlite3_changes(db));
    }
    if (op == "SUB" && a.size()==3) {
        sql("INSERT OR IGNORE INTO subs VALUES(?,?)",{topic,group});
        if (sqlite3_changes(db))
            sql("INSERT INTO delivery(grp,id,ready) SELECT ?,id,due FROM events WHERE topic=?",{group,topic});
        return "OK";
    }
    if (op == "PUB" && a.size()==5 && number(a[3])) {
        sql("INSERT OR IGNORE INTO events(topic,key,due,body) VALUES(?,?,?,?)",{topic,a[2],a[3],a[4]});
        bool fresh = sqlite3_changes(db);
        auto r = sql("SELECT id FROM events WHERE topic=? AND key=? AND due=? AND body=?",{topic,a[2],a[3],a[4]});
        if (r.empty()) return "ERR conflict";
        string id = r[0][0];
        if (fresh)
            sql("INSERT INTO delivery(grp,id,ready) SELECT grp,?,? FROM subs WHERE topic=?",{id,a[3],topic});
        return "OK "+id;
    }
    // An expired lease counts as a failed attempt, including a worker crash.
    if (op=="GET" || op=="STATS" || op=="DEAD")
        sql("UPDATE delivery SET state='dead',token='' WHERE grp=? AND state='pending' AND tries>=3 AND ready<=?",{group,ts});
    if (op=="GET" && a.size()==4 && number(a[3]) && stoll(a[3])>0 && stoll(a[3])<=3600000) {
        auto r = sql("SELECT d.id,e.body,lower(hex(randomblob(16))),tries+1 FROM delivery d JOIN events e ON e.id=d.id WHERE grp=? AND state='pending' AND ready<=? AND topic=? ORDER BY ready,d.id LIMIT 1",{group,ts,topic});
        if (r.empty()) return "EMPTY";
        auto& v = r[0];
        sql("UPDATE delivery SET token=?,ready=?,tries=tries+1 WHERE grp=? AND id=?",
            {v[2],to_string(now+stoll(a[3])),group,v[0]});
        return "OK "+v[0]+" "+v[2]+" "+v[3]+" "+v[1];
    }
    if ((op=="ACK" || op=="FAIL" || op=="EXTEND") && a.size()==6 && number(a[5]) && stoll(a[5])<=3600000) {
        string update = op=="ACK" ? "state='done',token='',ready=?" :
            op=="FAIL" ? "state=CASE WHEN tries>=3 THEN 'dead' ELSE 'pending' END,token='',ready=?" : "ready=?";
        sql(("UPDATE delivery SET "+update+" WHERE grp=? AND id=? AND token=? AND ready>? AND state='pending' AND id IN (SELECT id FROM events WHERE topic=?)").c_str(),
            {to_string(now+stoll(a[5])),group,a[3],a[4],ts,topic});
        return sqlite3_changes(db) ? "OK" : "ERR stale";
    }
    if (op=="REPLAY" && a.size()==4) {
        sql("UPDATE delivery SET state='pending',tries=0,ready=? WHERE grp=? AND id=? AND state='dead' AND id IN (SELECT id FROM events WHERE topic=?)",{ts,group,a[3],topic});
        return sqlite3_changes(db) ? "OK" : "ERR missing";
    }
    if (op=="DEAD" && a.size()==3) {
        string out="OK";
        for (auto& row:sql("SELECT d.id FROM delivery d JOIN events e ON e.id=d.id WHERE topic=? AND grp=? AND state='dead' ORDER BY d.id LIMIT 100",{topic,group}))
            out+=" "+row[0];
        return out;
    }
    if (op=="STATS" && a.size()==3) {
        string out="OK";
        for (auto& row:sql("SELECT state,count(*) FROM delivery d JOIN events e ON e.id=d.id WHERE topic=? AND grp=? GROUP BY state",{topic,group}))
            out+=" "+row[0]+"="+row[1];
        return out;
    }
    return "ERR arguments";
}

string request(string line) {
    if (line.find('\0')!=string::npos) return "ERR framing";
    istringstream in(line);
    Args a;
    for (string word; in>>word;) {
        if (a.size()>=6 || (word.size()>128 && !(a.size()==4 && a[0]=="PUB"))) return "ERR size";
        a.push_back(word);
    }
    if (a.size()<3) return "ERR arguments";
    lock_guard<mutex> lock(gate);
    sql("BEGIN IMMEDIATE");
    try {
        string reply=dispatch(a);
        sql("COMMIT");
        return reply;
    } catch (...) {
        sqlite3_exec(db,"ROLLBACK",nullptr,nullptr,nullptr);
        throw;
    }
}

void worker(int listener) {
    for (;;) {
        int fd=accept(listener,nullptr,nullptr);
        if (fd<0) { this_thread::sleep_for(chrono::milliseconds(10)); continue; }
        timeval timeout{3,0};
        setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout));
        setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout));
        string line, reply="ERR framing";
        char buf[8192];
        auto end=chrono::steady_clock::now()+chrono::seconds(3);
        while (chrono::steady_clock::now()<end) {
            auto n=read(fd,buf,sizeof(buf));
            if (n<=0 || line.size()+n>4*1024*1024) break;
            line.append(buf,n);
            if (line.back()=='\n') {
                try { reply=request(line); }
                catch (const exception&) { reply="ERR storage"; }
                break;
            }
        }
        reply+='\n';
        for (size_t sent=0;sent<reply.size();) {
            auto n=write(fd,reply.data()+sent,reply.size()-sent);
            if (n<=0) break;
            sent+=n;
        }
        close(fd);
    }
}

int main() {
    umask(0077);
    signal(SIGPIPE,SIG_IGN);
    int lock=open("broker.lock",O_CREAT|O_RDWR,0600);
    if (lock<0 || flock(lock,LOCK_EX|LOCK_NB)) return 1;
    if (sqlite3_open("broker.db",&db)!=SQLITE_OK) return 2;
    setup();
    int fd=socket(AF_UNIX,SOCK_STREAM,0);
    sockaddr_un addr{};
    addr.sun_family=AF_UNIX;
    strcpy(addr.sun_path,"broker.sock");
    struct stat st{};
    if (!lstat(addr.sun_path,&st) && S_ISSOCK(st.st_mode)) unlink(addr.sun_path);
    if (::bind(fd,reinterpret_cast<sockaddr*>(&addr),sizeof(addr)) || listen(fd,64)) {
        perror("listen"); return 3;
    }
    vector<thread> pool;
    for (int i=0;i<4;++i) pool.emplace_back(worker,fd);
    for (auto& t:pool) t.join();
}
