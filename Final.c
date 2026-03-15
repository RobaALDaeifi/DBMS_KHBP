#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <stdbool.h>
#include <pthread.h>
#include <unistd.h>
#define CLEAR_BUFFER while(getchar()!='\n');
#define BUFFER_SIZE 300
#define HASH_SIZE 211
#define MAX_TX 20

int getNextReservationID();

//helpers for add reservation
bool parseDateTime(const char *str, time_t *out);
bool overlaps(time_t s1, time_t e1, time_t s2, time_t e2);

//structs

typedef struct Company {
    int company_id;
    char name[100];
    char company_type[50];
    char location[100];
    struct Company* next;
} Company;

typedef struct User {
    int user_id;
    char first_name[50];
    char last_name[50];
    char email[100];
    char location[100];
    char tenant_type[50];
    char password[100];
    int company_id;
    int permission_id;
    struct User* next;
} User;

typedef struct AccessPermission {
    int permission_id;
    char notes[255];
    struct AccessPermission* next;
} AccessPermission;

typedef struct ParkingZone {
    int zone_id;
    char gate_number[50];
    char location[20];
    struct ParkingZone* next;
} ParkingZone;

typedef struct Slot {
    int slot_id;
    char slot_number[20];
    char availability_status[20];
    char slot_type[50];
    int zone_id;
    struct Slot* next;
} Slot;

typedef struct Vehicle {
    int vehicle_id;
    int plate_number;    
    char brand[50];
    char color[50];
    int user_id;
    struct Vehicle* next;
} Vehicle;


typedef struct Reservation {
    int reservation_id;
    char start_time[40];
    char end_time[40];
    char status[20];
    char purpose[100];
    int user_id;
    int slot_id;
    struct Reservation* next;
} Reservation;

typedef struct AccessBy {
    int permission_id;
    int zone_id;
    struct AccessBy* next;
} AccessBy;

typedef struct UserPhone {
    int user_id;
    char phone[25];
    struct UserPhone* next;
} UserPhone;

//list heads
Company* companyHead = NULL;
User* userHead = NULL;
AccessPermission* permissionHead = NULL;
ParkingZone* zoneHead = NULL;
Slot* slotHead = NULL;
Vehicle* vehicleHead = NULL;
Reservation* reservationHead = NULL;
AccessBy* accessByHead = NULL;
UserPhone* userPhoneHead = NULL;

//hash index nodes
typedef struct IntIndexNode {
    int key;
    void* ptr;
    struct IntIndexNode* next;
} IntIndexNode;



typedef struct PairIndexNode {
    int k1, k2;
    void* ptr;
    struct PairIndexNode* next;
} PairIndexNode;

typedef struct PhoneIndexNode {
    int uid;
    char phone[25];
    void* ptr;
    struct PhoneIndexNode* next;
} PhoneIndexNode;

//hash tables
// by int id
static IntIndexNode* companyIndex[HASH_SIZE];
static IntIndexNode* userIndex[HASH_SIZE];
static IntIndexNode* zoneIndex[HASH_SIZE];
static IntIndexNode* slotIndex[HASH_SIZE];
static IntIndexNode* reservationIndex[HASH_SIZE];
static IntIndexNode* permissionIndex[HASH_SIZE];
static IntIndexNode* vehiclePlateIndex[HASH_SIZE];

// access_by by permission_id, zone_id
static PairIndexNode* accessByIndex[HASH_SIZE];

// user_phone by user_id, phone
static PhoneIndexNode* userPhoneIndex[HASH_SIZE];

//locks
__thread int CURRENT_TID = -1;
pthread_mutex_t reservation_slock = PTHREAD_MUTEX_INITIALIZER; // protects readers counter
pthread_mutex_t reservation_xlock = PTHREAD_MUTEX_INITIALIZER; // exclusive write lock
pthread_mutex_t vehicle_mutex     = PTHREAD_MUTEX_INITIALIZER; // vehicles

int reservation_readers = 0;

//log action

#define LOG_FILE "DB_LOG.csv"
int currentUserID = 1;   // session user

void getCurrentDateTime(char *buffer, int size)
{
    time_t now = time(NULL);
    struct tm *t = localtime(&now);
    strftime(buffer, size, "%Y-%m-%d %H:%M:%S", t);
}

int getNextLogID()
{
    FILE *fp = fopen(LOG_FILE, "r");
    int id = 1;
    char line[512];
    if (!fp) return id;
    fgets(line, sizeof(line), fp);    // skip header
    while (fgets(line, sizeof(line), fp)) id++;
    fclose(fp);
    return id;
}

void writeHeaderIfNeeded()
{
    FILE *fp = fopen(LOG_FILE, "r");
    if (!fp)
    {
        fp = fopen(LOG_FILE, "w");
        fprintf(fp,"LogID,TableName,ColumnName,ID,OldValue,NewValue,ActionType,UserID,LogDate\n");
    }
    fclose(fp);
}

void writeLog(const char *table, const char *column, int id,
              const char *oldVal, const char *newVal, const char *action)
{
    writeHeaderIfNeeded();

    FILE *fp = fopen(LOG_FILE, "a");
    if (!fp) return;

    char crrent_DateTime[30]; 
    getCurrentDateTime(crrent_DateTime, sizeof(crrent_DateTime));
    // buffers for old, new values
    char safeOldVal[300], safeNewVal[300];
    strcpy(safeOldVal, oldVal ? oldVal : "NULL");
    strcpy(safeNewVal, newVal ? newVal : "NULL");

    //rm \n 
    safeOldVal[strcspn(safeOldVal, "\r\n")] = 0;
    safeNewVal[strcspn(safeNewVal, "\r\n")] = 0;

    for (int i = 0; safeOldVal[i]; i++)
    if (safeOldVal[i] == ',') safeOldVal[i] = ';';

    for (int i = 0; safeNewVal[i]; i++)
    if (safeNewVal[i] == ',') safeNewVal[i] = ';';

    fprintf(fp, "%d,%s,%s,%d,%s,%s,%s,%d,%s\n",
        getNextLogID(),table,column,id,safeOldVal,safeNewVal,action,currentUserID,crrent_DateTime);
    fclose(fp);
}

void logCC(const char *event, int tid, const char *details)
{
    char buffer[120];
    sprintf(buffer, "T%d %s", tid, details);
    writeLog("Concurrency","Thread",tid,event,buffer,"ConcurrencyControl");
}

////

void readLine(char *buffer, int size)
{
    fgets(buffer, size, stdin);
    buffer[strcspn(buffer, "\n")] = 0;
}

//hash functions 
int hashInt(int key)
{
    if(key < 0) key = -key;
    return key % HASH_SIZE;
}

//made for m:m
int hashPair(int a, int b)
{
    return (a * 31 + b) % HASH_SIZE;
}


int hashUserPhone(int uid, const char* phone)
{
    unsigned int h = uid;
    for(int i=0; phone[i]; i++)
        h = h * 31 + phone[i];
    return h % HASH_SIZE;
}


static void clearIntIndex(IntIndexNode* table[])
{
    for (int i = 0; i < HASH_SIZE; i++)
    {
        IntIndexNode* cur = table[i];
        while (cur)
        {
            IntIndexNode* nxt = cur->next;
            free(cur);
            cur = nxt;
        }
        table[i] = NULL;
    }
}

static void clearPairIndex(PairIndexNode* table[])
{
    for (int i = 0; i < HASH_SIZE; i++)
    {
        PairIndexNode* cur = table[i];
        while (cur)
        {
            PairIndexNode* nxt = cur->next;
            free(cur);
            cur = nxt;
        }
        table[i] = NULL;
    }
}

static void clearPhoneIndex(PhoneIndexNode* table[])
{
    for (int i = 0; i < HASH_SIZE; i++)
    {
        PhoneIndexNode* cur = table[i];
        while (cur)
        {
            PhoneIndexNode* nxt = cur->next;
            free(cur);
            cur = nxt;
        }
        table[i] = NULL;
    }
}

static void initAllIndexes()
{
    clearIntIndex(companyIndex);
    clearIntIndex(userIndex);
    clearIntIndex(zoneIndex);
    clearIntIndex(slotIndex);
    clearIntIndex(reservationIndex);
    clearIntIndex(permissionIndex);
    clearIntIndex(vehiclePlateIndex);
    clearPairIndex(accessByIndex);
    clearPhoneIndex(userPhoneIndex);
}

//lock functions 

void reservation_lock(char op)
{
    if (op == 'r')   // S lock -- shared 
    {
        pthread_mutex_lock(&reservation_slock);
        reservation_readers++;
        if (reservation_readers == 1) //first reader locks the wriitng 
            pthread_mutex_lock(&reservation_xlock);
        pthread_mutex_unlock(&reservation_slock);
    }
    else             // x lock --Exclusive 
    {
        pthread_mutex_lock(&reservation_xlock);
    }

    writeLog("Locks", "Reservations",
             CURRENT_TID,
             "UnLocked",
             (op == 'r' ? "S-Lock_Granted" : "X-lock_Granted"),
             "Lock_Granted");

    printf("User %d: lock granted on reservations.\n", CURRENT_TID);
}

void reservation_unlock(char op)
{
    if (op == 'r')
    {
        pthread_mutex_lock(&reservation_slock);
        reservation_readers--;
        if (reservation_readers == 0) //lasr user readering--> allow writing
        pthread_mutex_unlock(&reservation_xlock);
        pthread_mutex_unlock(&reservation_slock);
    }
    else
    {
        pthread_mutex_unlock(&reservation_xlock);
    }

    writeLog("Locks", "Reservations",
             CURRENT_TID,
             "Locked",
             "UnLocked",
             "Lock_Released");

    printf("User %d: end. Release lock.\n", CURRENT_TID);
}
void vehicle_lock()
{
    pthread_mutex_lock(&vehicle_mutex);

    writeLog("Locks", "Vehicles",
             CURRENT_TID,
             "UnLocked",
             "X-lock_Granted",
             "Lock_Granted");

    printf("User %d: lock granted on vehicles.\n", CURRENT_TID);
}

void vehicle_unlock()
{
    writeLog("Locks", "Vehicles",
             CURRENT_TID,
             "Locked",
             "UnLocked",
             "LockReleased");

    pthread_mutex_unlock(&vehicle_mutex);

    printf("User %d: end. Release lock.\n", CURRENT_TID);
}

//insert, find , remove for each index

static void intIndexInsert(IntIndexNode* table[], int key, void* ptr)
{
    unsigned int h = hashInt(key);
    IntIndexNode* n = (IntIndexNode*)malloc(sizeof(IntIndexNode));
    n->key = key;
    n->ptr = ptr;
    n->next = table[h];
    table[h] = n;
}

static void* intIndexFind(IntIndexNode* table[], int key)
{
    unsigned int h = hashInt(key);
    IntIndexNode* cur = table[h];
    while (cur)
    {
        if (cur->key == key) return cur->ptr;
        cur = cur->next;
    }
    return NULL;
}

static void intIndexRemove(IntIndexNode* table[], int key)
{
    unsigned int h = hashInt(key);
    IntIndexNode* cur = table[h];
    IntIndexNode* prev = NULL;
    while (cur)
    {
        if (cur->key == key)
        {
            if (!prev) table[h] = cur->next;
            else prev->next = cur->next;
            free(cur);
            return;
        }
        prev = cur;
        cur = cur->next;
    }
}
static void pairIndexInsert(PairIndexNode* table[], int a, int b, void* ptr)
{
    unsigned int h = hashPair(a, b);
    PairIndexNode* n = (PairIndexNode*)malloc(sizeof(PairIndexNode));
    n->k1 = a; n->k2 = b;
    n->ptr = ptr;
    n->next = table[h];
    table[h] = n;
}

static void* pairIndexFind(PairIndexNode* table[], int a, int b)
{
    unsigned int h = hashPair(a, b);
    PairIndexNode* cur = table[h];
    while (cur)
    {
        if (cur->k1 == a && cur->k2 == b) return cur->ptr;
        cur = cur->next;
    }
    return NULL;
}

static void pairIndexRemove(PairIndexNode* table[], int a, int b)
{
    unsigned int h = hashPair(a, b);
    PairIndexNode* cur = table[h];
    PairIndexNode* prev = NULL;
    while (cur)
    {
        if (cur->k1 == a && cur->k2 == b)
        {
            if (!prev) table[h] = cur->next;
            else prev->next = cur->next;
            free(cur);
            return;
        }
        prev = cur;
        cur = cur->next;
    }
}

static void phoneIndexInsert(PhoneIndexNode* table[], int uid, const char* phone, void* ptr)
{
    unsigned int h = hashUserPhone(uid, phone);
    PhoneIndexNode* n = (PhoneIndexNode*)malloc(sizeof(PhoneIndexNode));
    n->uid = uid;
    strncpy(n->phone, phone, sizeof(n->phone)-1);
    n->phone[sizeof(n->phone)-1] = '\0';
    n->ptr = ptr;
    n->next = table[h];
    table[h] = n;
}

static void* phoneIndexFind(PhoneIndexNode* table[], int uid, const char* phone)
{
    unsigned int h = hashUserPhone(uid, phone);
    PhoneIndexNode* cur = table[h];
    while (cur)
    {
        if (cur->uid == uid && strcmp(cur->phone, phone) == 0) return cur->ptr;
        cur = cur->next;
    }
    return NULL;
}

static void phoneIndexRemove(PhoneIndexNode* table[], int uid, const char* phone)
{
    unsigned int h = hashUserPhone(uid, phone);
    PhoneIndexNode* cur = table[h];
    PhoneIndexNode* prev = NULL;
    while (cur)
    {
        if (cur->uid == uid && strcmp(cur->phone, phone) == 0)
        {
            if (!prev) table[h] = cur->next;
            else prev->next = cur->next;
            free(cur);
            return;
        }
        prev = cur;
        cur = cur->next;
    }
}

//find by id indexing function definitions 
Company* findCompanyByID(int id)
{
     return (Company*)intIndexFind(companyIndex, id); 
}
User* findUserByID(int id) 
{
     return (User*)intIndexFind(userIndex, id);
}
ParkingZone* findZoneByID(int id) 
{
     return (ParkingZone*)intIndexFind(zoneIndex, id); 
}
Slot* findSlotByID(int id) 
{ 
    return (Slot*)intIndexFind(slotIndex, id); 
}
Reservation* findReservationByID(int id) 
{
     return (Reservation*)intIndexFind(reservationIndex, id);
}
AccessPermission* findPermissionByID(int id) 
{
     return (AccessPermission*)intIndexFind(permissionIndex, id); 
}
Vehicle* findVehicleByPlate(int plate)
{
    return (Vehicle*)intIndexFind(vehiclePlateIndex, plate);
}

AccessBy* findAccessBy(int pid, int zid) 
{ 
    return (AccessBy*)pairIndexFind(accessByIndex, pid, zid);
}
UserPhone* findUserPhone(int uid, const char* phone) 
{
     return (UserPhone*)phoneIndexFind(userPhoneIndex, uid, phone); 
}


//add 
void addCompany() {
    int id;
    printf("Enter Company ID: ");
    scanf("%d", &id);

    if (findCompanyByID(id)) {
        printf("error!!: Company with this ID already exists!\n");
        return;
    }

    Company* c = (Company*)malloc(sizeof(Company));
    c->company_id = id;
    printf("Enter Name: ");
    scanf("%s", c->name);
    printf("Enter Type: ");
    scanf("%s", c->company_type);
    printf("Enter Location: ");
    scanf("%s", c->location);

    c->next = companyHead;
    companyHead = c;

    intIndexInsert(companyIndex, c->company_id, c);

    printf(" Company added :) \n");
    writeLog("company","company_id",id,"NULL","new","add");
}

void addUser() {
    int id;
    printf("ID: ");
    scanf("%d", &id);

    if (findUserByID(id)) {
        printf(" error!!: User with this ID already exists!\n");
        return;
    }

    User* u = (User*)malloc(sizeof(User));
    u->user_id = id;
    printf("First: ");
    scanf("%s", u->first_name);
    printf("Last: ");
    scanf("%s", u->last_name);
    printf("Email: ");
    scanf("%s", u->email);
    printf("Location: ");
    scanf("%s", u->location);
    printf("Tenant Type: ");
    scanf("%s", u->tenant_type);
    printf("Password: ");
    scanf("%s", u->password);
    printf("Company ID: ");
    scanf("%d", &u->company_id);
    printf("Permission ID: ");
    scanf("%d", &u->permission_id);

    u->next = userHead;
    userHead = u;

    intIndexInsert(userIndex, u->user_id, u);

    printf(" User added :) \n");
   writeLog("Companies","company_id",id,"NULL","new","add");

}

void addVehicle()
{
    Vehicle* v = (Vehicle*)malloc(sizeof(Vehicle));

    printf("Vehicle ID: ");
    scanf("%d", &v->vehicle_id);

    printf("Plate Number: ");
    scanf("%d", &v->plate_number);

    if (findVehicleByPlate(v->plate_number))
    {
        printf("This plate already exists!\n");
        free(v);
        return;
    }

    printf("Brand: ");
    scanf("%s", v->brand);

    printf("Color: ");
    scanf("%s", v->color);

    printf("Owner User ID: ");
    scanf("%d", &v->user_id);

    if (!findUserByID(v->user_id))
    {
        printf("User does not exist!\n");
        free(v);
        return;
    }

    v->next = vehicleHead;
    vehicleHead = v;

    intIndexInsert(vehiclePlateIndex, v->plate_number, v);

    printf("Vehicle added successfully!\n");
    //log
    char idStr[20];
    sprintf(idStr,"%d",v->vehicle_id);
    writeLog("Vehicles","vehicle_id",v->vehicle_id,"NULL",idStr,"add");


}

void addZone()
{
    ParkingZone* z = (ParkingZone*)malloc(sizeof(ParkingZone));

    printf("Zone ID: ");
    scanf("%d", &z->zone_id);

    if (findZoneByID(z->zone_id))
    {
        printf("Zone already exists!\n");
        free(z);
        return;
    }

    printf("Gate Number (Gate1 / Gate2 / Gate3 / Gate4): ");
    scanf("%s", z->gate_number);

    printf("Zone Location (Employees / Students / Visitors / Paid / Staff): ");
    scanf("%s", z->location);

    z->next = zoneHead;
    zoneHead = z;

    intIndexInsert(zoneIndex, z->zone_id, z);

    printf("Parking Zone added successfully!\n");

    char idStr[20];
    sprintf(idStr,"%d",z->zone_id);
    writeLog("Zones","zone_id",z->zone_id,"NULL",idStr,"add");


}

void addSlot()
{
    CLEAR_BUFFER;

    Slot* s = (Slot*)malloc(sizeof(Slot));

    printf("Slot ID: ");
    scanf("%d", &s->slot_id);

    if (findSlotByID(s->slot_id))
    {
        printf("Slot already exists!\n");
        free(s);
        return;
    }

    printf("Slot Number (ex: A1, B12): ");
    scanf("%s", s->slot_number);

    printf("Status (Available / Reserved): ");
    scanf("%s", s->availability_status);

    printf("Slot Type (Staff / Employees / Students / Paid): ");
    scanf("%s", s->slot_type);

    printf("Zone ID: ");
    scanf("%d", &s->zone_id);

    if (!findZoneByID(s->zone_id))
    {
        printf("Zone does not exist!\n");
        free(s);
        return;
    }

    s->next = slotHead;
    slotHead = s;

    intIndexInsert(slotIndex, s->slot_id, s);

    printf("Slot added successfully!\n");
    char idStr[20];
    sprintf(idStr,"%d",s->slot_id);
    writeLog("Slots","slot_id",s->slot_id,"NULL",idStr,"add");


}
int getNextReservationID()
{
    int max = 0;
    Reservation* r = reservationHead;
    while (r)
    {
        if (r->reservation_id > max)
            max = r->reservation_id;
        r = r->next;
    }
    return max + 1;
}

void addReservation()
{
    Reservation* r = (Reservation*)malloc(sizeof(Reservation));

    r->reservation_id = getNextReservationID();
    printf("New Reservation ID: %d\n", r->reservation_id);

    printf("Enter User ID: ");
    scanf("%d", &r->user_id);

    User* u = findUserByID(r->user_id);
    if (!u)
    {
        printf("User not found!\n");
        free(r);
        return;
    }

    printf("\nAllowed Parking Zones for User %d:\n", r->user_id);
    AccessBy* ab = accessByHead;
    int hasZone = 0;

    while (ab)
    {
        if (ab->permission_id == u->permission_id)
        {
            ParkingZone* z = findZoneByID(ab->zone_id);
            if (z)
            {
                printf("Zone %d | Gate: %s | Type: %s\n",
                       z->zone_id, z->gate_number, z->location);
                hasZone = 1;
            }
        }
        ab = ab->next;
    }

    if (!hasZone)
    {
        printf("User has no allowed zones!\n");
        free(r);
        return;
    }

    printf("\nAvailable Slots in Your Allowed Zones:\n");
    Slot* s = slotHead;
    int found = 0;

    while (s)
    {
        if (strcmp(s->availability_status, "Available") == 0)
        {
            if (findAccessBy(u->permission_id, s->zone_id))
            {
                ParkingZone* z = findZoneByID(s->zone_id);
                printf("Slot %d (%s) | Zone %d | Gate %s\n",
                       s->slot_id, s->slot_number, s->zone_id, z->gate_number);
                found = 1;
            }
        }
        s = s->next;
    }

    if (!found)
    {
        printf("No available slots for your zones!\n");
        free(r);
        return;
    }

    printf("\nChoose Slot ID: ");
    scanf("%d", &r->slot_id);

    Slot* slot = findSlotByID(r->slot_id);
    if (!slot || strcmp(slot->availability_status, "Available") != 0)
    {
        printf("Invalid slot selection!\n");
        free(r);
        return;
    }

    if (!findAccessBy(u->permission_id, slot->zone_id))
    {
        printf("You are NOT allowed to park in this zone!\n");
        free(r);
        return;
    }

    CLEAR_BUFFER;
    printf("Start Time (YYYY-MM-DD HH:MM): ");
    fgets(r->start_time, sizeof(r->start_time), stdin);
    r->start_time[strcspn(r->start_time, "\n")] = 0;

    printf("End Time (YYYY-MM-DD HH:MM): ");
    fgets(r->end_time, sizeof(r->end_time), stdin);
    r->end_time[strcspn(r->end_time, "\n")] = 0;

    printf("Purpose (Visitor/Parking): ");
    fgets(r->purpose, sizeof(r->purpose), stdin);
    r->purpose[strcspn(r->purpose, "\n")] = 0;

    time_t ns, ne;
    if (!parseDateTime(r->start_time, &ns) || !parseDateTime(r->end_time, &ne))
    {
        printf("Invalid date format!\n");
        free(r);
        return;
    }

    Reservation* cur = reservationHead;
    while (cur)
    {
        if (cur->slot_id == r->slot_id && strcmp(cur->status, "Active") == 0)
        {
            time_t os, oe;
            parseDateTime(cur->start_time, &os);
            parseDateTime(cur->end_time, &oe);
            if (overlaps(ns, ne, os, oe))
            {
                printf("Slot already booked at this time!\n");

                writeLog("Reservations", "slot_id", r->slot_id,"Overlapping Active", "Rejected", "Add");

                free(r);
                return;
            }
        }
        cur = cur->next;
    }

    strcpy(r->status, "Active");
    strcpy(slot->availability_status, "Reserved");

    r->next = reservationHead;
    reservationHead = r;
    intIndexInsert(reservationIndex, r->reservation_id, r);

    ParkingZone* z = findZoneByID(slot->zone_id);
    printf("\nReservation CONFIRMED :) \n");
    printf("Gate: %s | Slot: %s | Zone: %d\n",
           z->gate_number, slot->slot_number, slot->zone_id);

    char idStr[20];
    sprintf(idStr, "%d", r->reservation_id);
    writeLog("Reservations", "reservation_id", r->reservation_id,
             "NULL", idStr, "Add");
}


void addPermission()
{
    CLEAR_BUFFER;

    AccessPermission* p = (AccessPermission*)malloc(sizeof(AccessPermission));

    printf("Permission ID: ");
    scanf("%d", &p->permission_id);

    if (findPermissionByID(p->permission_id))
    {
        printf("Permission already exists!\n");
        free(p);
        return;
    }

    CLEAR_BUFFER;
    printf("Permission Notes (who can access which zones): ");
    fgets(p->notes, sizeof(p->notes), stdin);
    p->notes[strcspn(p->notes, "\n")] = 0;

    p->next = permissionHead;
    permissionHead = p;

    intIndexInsert(permissionIndex, p->permission_id, p);

    printf("Access Permission added successfully!\n");
    char idStr[20];
    sprintf(idStr,"%d",p->permission_id);
    writeLog("AccessPermissions","permission_id",p->permission_id,"NULL",idStr,"INSERT");


}

void addAccessBy()
{
    AccessBy* a = (AccessBy*)malloc(sizeof(AccessBy));

    printf("Permission ID: ");
    scanf("%d", &a->permission_id);

    printf("Zone ID: ");
    scanf("%d", &a->zone_id);

    if (!findPermissionByID(a->permission_id))
    {
        printf("Permission not found!\n");
        free(a);
        return;
    }

    if (!findZoneByID(a->zone_id))
    {
        printf("Zone not found!\n");
        free(a);
        return;
    }

    if (findAccessBy(a->permission_id, a->zone_id))
    {
        printf("This mapping already exists!\n");
        free(a);
        return;
    }

    a->next = accessByHead;
    accessByHead = a;

    pairIndexInsert(accessByIndex, a->permission_id, a->zone_id, a);

    printf("AccessBy mapping added successfully!\n");
   char keyStr[50];
    sprintf(keyStr,"%d-%d",a->permission_id,a->zone_id);
    writeLog("AccessBy","permission_zone",a->permission_id,"NULL",keyStr,"INSERT");


}

void addUserPhone()
{
    UserPhone* up = (UserPhone*)malloc(sizeof(UserPhone));

    printf("User ID: ");
    scanf("%d", &up->user_id);
    CLEAR_BUFFER;

    if (!findUserByID(up->user_id))
    {
        printf("User not found!\n");
        free(up);
        return;
    }

    printf("Phone: ");
    readLine(up->phone, sizeof(up->phone));

    if (findUserPhone(up->user_id, up->phone))
    {
        printf("This phone already exists for this user!\n");
        free(up);
        return;
    }

    up->next = userPhoneHead;
    userPhoneHead = up;

    phoneIndexInsert(userPhoneIndex, up->user_id, up->phone, up);

    printf("Phone added.\n");
    char keyStr[50];
    sprintf(keyStr,"%d-%s",up->user_id,up->phone);
    writeLog("UserPhones","user_id_phone",up->user_id,"NULL",keyStr,"INSERT");

}

//select
void listCompanies() {
    if (!companyHead) {
        printf(" No companies found!\n");
        return;
    }
    Company* t = companyHead;
    while (t) {
        printf("%d | %s | %s | %s\n",
               t->company_id, t->name, t->company_type, t->location);
        t = t->next;
    }
     writeLog("Company", "SelectAll",0, "-", "-", "Select-All");
}

void listUsers() {
    User* t = userHead;
    while (t) {
        Company* c = findCompanyByID(t->company_id);
        printf("%d | %s %s | %s | Company: %s\n",
               t->user_id,
               t->first_name,
               t->last_name,
               t->email,
               c ? c->name : "UNKNOWN");
        t = t->next;
    }
         writeLog("Users", "SelectAll",0, "-", "-", "Select-All");

}

void listVehicles()
{
    Vehicle* v = vehicleHead;
    while (v)
    {
        User* u = findUserByID(v->user_id);
       printf("%d | %d | %s | %s | Owner: %s %s\n",
       v->vehicle_id, v->plate_number, v->brand, v->color,
               u ? u->first_name : "UNKNOWN",
               u ? u->last_name : "");
        v = v->next;
    }
         writeLog("Vehicles", "SelectAll",0, "-", "-", "Select-All");

}

void listZones()
{
    ParkingZone* z = zoneHead;
    while (z)
    {
        printf("ZoneID: %d | Gate: %s | Type: %s\n",
               z->zone_id, z->gate_number, z->location);
        z = z->next;
    }
    writeLog("Vehicles", "SelectAll",0, "-", "-", "Select-All");

}

void listSlots()
{
    Slot* s = slotHead;
    if (!s) { printf("No slots found.\n"); return; }

    while (s)
    {
        printf("%d | %s | %s | %s | Zone %d\n",
               s->slot_id, s->slot_number,
               s->availability_status, s->slot_type, s->zone_id);
        s = s->next;
    }
    writeLog("Slots", "SelectAll",0, "-", "-", "Select-All");
}

void listSlotsByZone()
{
    int zid;
    printf("Enter Zone ID: ");
    scanf("%d", &zid);

    Slot* s = slotHead;
    int found = 0;

    while (s)
    {
        if (s->zone_id == zid)
        {
            printf("%d | %s | %s | %s\n",
                   s->slot_id, s->slot_number,
                   s->availability_status, s->slot_type);
            found = 1;
        }
        s = s->next;
    }

    if (!found) printf("No slots in this zone.\n");
    writeLog("Slots", "Slots-all",zid, "-", "-", "Select-byzone");
}
void listReservations()
{
    Reservation* r = reservationHead;

    if (!r) {
        printf("No reservations found.\n");
        return;
    }

    while (r)
    {
        printf("%d | User %d | Slot %d | %s to %s | %s\n",
               r->reservation_id, r->user_id, r->slot_id,
               r->start_time, r->end_time, r->status);
        r = r->next;
    }
    writeLog("Rservations", "Reservations-all",0, "-", "-", "Select-All");
}

void listPermissions()
{
    AccessPermission* p = permissionHead;
    if (!p) { printf("No permissions found.\n"); return; }

    while (p)
    {
        printf("%d | %s\n", p->permission_id, p->notes);
        p = p->next;
    }
    writeLog("Permissions", "Permissions-all",0, "-", "-", "Select-All");
}
void listAccessBy()
{
    AccessBy* a = accessByHead;
    if (!a) {
        printf("No access mappings found.\n");
        writeLog("AccessBy", "mapping", 0, "-", "-", "SELECT_ALL");
        return;
    }

    writeLog("AccessBy", "mapping", 0, "-", "-", "SELECT_ALL");

    while (a)
    {
        printf("Permission %d -> Zone %d\n", a->permission_id, a->zone_id);
        a = a->next;
    }
}
void listUserPhones()
{
    UserPhone* t = userPhoneHead;
    if (!t) {
        printf("No phones found.\n");
        writeLog("UserPhones", "phone", 0, "-", "-", "SELECT_ALL");
        return;
    }

    writeLog("UserPhones", "phone", 0, "-", "-", "SELECT_ALL");

    while (t)
    {
        printf("User %d -> %s\n", t->user_id, t->phone);
        t = t->next;
    }
}

//view by id
void viewCompany() {
    int id; printf("Enter ID: ");
    scanf("%d", &id);

    //indixing O(1)
    Company* t = findCompanyByID(id);
    if (t) {
        printf("%d | %s | %s | %s\n",
               t->company_id, t->name,
               t->company_type, t->location);
        return;
    }
    printf(" Not found.\n");
     writeLog("Company", "comapny-id", id, "-", "-", "Selectbyid");
}

void viewUserByID()
{
    int id;
    printf("Enter User ID: ");
    scanf("%d", &id);

    User* u = findUserByID(id);
    if (!u) { printf("Not found.\n"); return; }

    printf("%d | %s %s | %s | %s | %s | Company ID: %d | Permission ID: %d\n",
           u->user_id, u->first_name, u->last_name,
           u->email, u->location, u->tenant_type,
           u->company_id, u->permission_id);
    writeLog("Users", "User-id", id, "-", "-", "Selectbyid");

}

void viewVehicle()
{
    int plate;
    printf("Enter Plate Number: ");
    scanf("%d", &plate);

    Vehicle* v = findVehicleByPlate(plate);
    if (!v)
    {
        printf("Vehicle not found.\n");
        return;
    }

    User* u = findUserByID(v->user_id);

    printf("Vehicle ID: %d\n", v->vehicle_id);
    printf("Plate: %d\n", v->plate_number);
    printf("Brand: %s\n", v->brand);
    printf("Color: %s\n", v->color);
    printf("Owner: %s %s\n",
           u ? u->first_name : "UNKNOWN",
           u ? u->last_name : "");
    writeLog("Vehicle", "Vehicle-id", plate, "-", "-", "Selectbyid");
}

void viewZone()
{
    int id;
    printf("Enter Zone ID: ");
    scanf("%d", &id);

    ParkingZone* z = findZoneByID(id);
    if (!z)
    {
        printf("Zone not found!\n");
        return;
    }

    printf("Zone ID: %d\nGate: %s\nType: %s\n",
           z->zone_id, z->gate_number, z->location);
    writeLog("Zone", "zone-id", id, "-", "-", "Selectbyid");
}
void viewReservationByID()
{
    int id;

    printf("Enter Reservation ID: ");
    scanf("%d", &id);

    Reservation* r = findReservationByID(id);
    if (!r)
    {
        printf("Reservation not found.\n");
        return;
    }

    printf("Reservation ID: %d\n", r->reservation_id);
    printf("User ID: %d\n", r->user_id);
    printf("Slot ID: %d\n", r->slot_id);
    printf("From: %s\n", r->start_time);
    printf("To: %s\n", r->end_time);
    printf("Status: %s\n", r->status);
    printf("Purpose: %s\n", r->purpose);

    writeLog("Reservations", "reservations-id", id, "-", "-", "Selectbyid");

}

void viewPermissionByID()
{
    int id;
    printf("Enter Permission ID: ");
    scanf("%d", &id);

    AccessPermission* p = findPermissionByID(id);
    if (!p)
    {
        printf("Permission not found.\n");
        return;
    }

    printf("Permission ID: %d\n", p->permission_id);
    printf("Notes: %s\n", p->notes);
    writeLog("Permission", "permission-id", id, "-", "-", "Selectbyid");

}
void viewAccessBy()
{
    int pid, zid;
    printf("Enter Permission ID: ");
    scanf("%d", &pid);
    printf("Enter Zone ID: ");
    scanf("%d", &zid);

    AccessBy* a = findAccessBy(pid, zid);
    if (!a)
    {
        printf("Access mapping not found.\n");
        return;
    }
    writeLog("AccessBy", "permission_id+zone_id", pid, "-", "-", "SelectAcessByid");
    printf("Permission %d has access to Zone %d\n", a->permission_id, a->zone_id);
}


void listPhonesByUser()
{
    int uid;
    printf("Enter User ID: ");
    scanf("%d", &uid);

    UserPhone* t = userPhoneHead;
    int found = 0;

    while (t)
    {
        if (t->user_id == uid)
        {
            printf("%s\n", t->phone);
            found = 1;
        }
        t = t->next;
    }
    if (!found) printf("No phones for this user.\n");
     writeLog("UserPhones", "user_id", uid, "-", "-", "Selectbyid");
}

//update
void updateCompany() {
    int id;
    printf("Enter ID: ");
    scanf("%d", &id);

    Company* t = findCompanyByID(id);
    if (!t) return;

    char oldName[100], newName[100];
    char oldType[50], newType[50];
    char oldLoc[100], newLoc[100];

    strcpy(oldName, t->name);
    strcpy(oldType, t->company_type);
    strcpy(oldLoc, t->location);

    printf("New Name: ");
    scanf("%s", t->name);
    printf("New Type: ");
    scanf("%s", t->company_type);
    printf("New Location: ");
    scanf("%s", t->location);

    strcpy(newName, t->name);
    strcpy(newType, t->company_type);
    strcpy(newLoc, t->location);

    writeLog("Company", "name", id, oldName, newName, "Update");
    writeLog("Company", "company_type", id, oldType, newType, "Update");
    writeLog("Company", "location", id, oldLoc, newLoc, "Update");

    printf("Company updated.\n");
}
void updateUser() {
    int id;
    printf("Enter ID: ");
    scanf("%d", &id);

    User* t = findUserByID(id);
    if (!t) return;

    char oldEmail[100], newEmail[100];
    char oldLoc[100], newLoc[100];

    strcpy(oldEmail, t->email);
    strcpy(oldLoc, t->location);

    printf("New Email: ");
    scanf("%s", t->email);
    printf("New Location: ");
    scanf("%s", t->location);

    strcpy(newEmail, t->email);
    strcpy(newLoc, t->location);

    writeLog("Users", "email", id, oldEmail, newEmail, "Update");
    writeLog("Users", "location", id, oldLoc, newLoc, "Update");

    printf("User updated.\n");
}
void updateVehicle()
{
    int plate;
    printf("Enter Plate Number to update: ");
    scanf("%d", &plate);

    Vehicle* v = findVehicleByPlate(plate);
    if (!v) return;

    char oldBrand[50], newBrand[50];
    char oldColor[50], newColor[50];

    strcpy(oldBrand, v->brand);
    strcpy(oldColor, v->color);

    printf("New Brand: ");
    scanf("%s", v->brand);
    printf("New Color: ");
    scanf("%s", v->color);

    strcpy(newBrand, v->brand);
    strcpy(newColor, v->color);

    writeLog("Vehicles", "brand", plate, oldBrand, newBrand, "Update");
    writeLog("Vehicles", "color", plate, oldColor, newColor, "Update");

    printf("Vehicle updated successfully!\n");
}
void updateZone()
{
    int id;
    printf("Enter Zone ID to update: ");
    scanf("%d", &id);

    ParkingZone* z = findZoneByID(id);
    if (!z) return;

    char oldGate[50], newGate[50];
    char oldLoc[20], newLoc[20];

    strcpy(oldGate, z->gate_number);
    strcpy(oldLoc, z->location);

    printf("New Gate Number: ");
    scanf("%s", z->gate_number);
    printf("New Type: ");
    scanf("%s", z->location);

    strcpy(newGate, z->gate_number);
    strcpy(newLoc, z->location);

    writeLog("Zones", "gate_number", id, oldGate, newGate, "Update");
    writeLog("Zones", "location", id, oldLoc, newLoc, "Update");

    printf("Zone updated.\n");
}
void updateSlot()
{
    int id;
    printf("Enter Slot ID: ");
    scanf("%d", &id);

    Slot* s = findSlotByID(id);
    if (!s) return;

    char oldStatus[20], newStatus[20];
    char oldType[50], newType[50];

    strcpy(oldStatus, s->availability_status);
    strcpy(oldType, s->slot_type);

    printf("New Status: ");
    scanf("%s", s->availability_status);
    printf("New Slot Type: ");
    scanf("%s", s->slot_type);

    strcpy(newStatus, s->availability_status);
    strcpy(newType, s->slot_type);

    writeLog("Slots", "availability_status", id, oldStatus, newStatus, "Update");
    writeLog("Slots", "slot_type", id, oldType, newType, "Update");

    printf("Slot updated.\n");
}
void updateReservation()
{
    int id;
    printf("Enter Reservation ID to update: ");
    scanf("%d", &id);

    Reservation* r = findReservationByID(id);
    if (!r) {
        printf("Reservation not found.\n");
        return;
    }

    CLEAR_BUFFER;

    char oldPurpose[100], oldStatus[50];
    strcpy(oldPurpose, r->purpose);
    strcpy(oldStatus, r->status);

    printf("New Purpose (e.g., Work Parking / Visitor): ");
    fgets(r->purpose, sizeof(r->purpose), stdin);
    r->purpose[strcspn(r->purpose, "\n")] = 0;

    printf("New Status (Active / Completed): ");
    fgets(r->status, sizeof(r->status), stdin);
    r->status[strcspn(r->status, "\n")] = 0;

    printf("Reservation updated.\n");

    //  logs for each field changed
    if (strcmp(oldPurpose, r->purpose) != 0) {
        writeLog("Reservations", "purpose", id, oldPurpose, r->purpose, "Update");
    }

    if (strcmp(oldStatus, r->status) != 0) {
        writeLog("Reservations", "status", id, oldStatus, r->status, "Update");
    }

}

void updatePermission()
{
    int id;
    printf("Enter Permission ID: ");
    scanf("%d", &id);

    AccessPermission* p = findPermissionByID(id);
    if (!p) {
        printf("Permission not found.\n");
        return;
    }

    char oldNotes[255], newNotes[255];
    strcpy(oldNotes, p->notes);

    CLEAR_BUFFER;
    printf("New Notes: ");
    fgets(p->notes, sizeof(p->notes), stdin);
    p->notes[strcspn(p->notes, "\n")] = 0;  // remove newline
    strcpy(newNotes, p->notes);

    writeLog("Permissions", "notes", id, oldNotes, newNotes, "Update");

    printf("Permission updated.\n");
}
void updateAccessBy()
{
    int oldPid, oldZid;
    printf("Enter current Permission ID: ");
    scanf("%d", &oldPid);
    printf("Enter current Zone ID: ");
    scanf("%d", &oldZid);

    AccessBy* a = findAccessBy(oldPid, oldZid);
    if (!a) {
        printf("Mapping not found.\n");
        return;
    }

    int newPid, newZid;
    printf("New Permission ID: ");
    scanf("%d", &newPid);
    printf("New Zone ID: ");
    scanf("%d", &newZid);

    if (!findPermissionByID(newPid) || !findZoneByID(newZid)) {
        printf("Invalid new permission or zone.\n");
        return;
    }

    if (findAccessBy(newPid, newZid)) {
        printf("This new mapping already exists!\n");
        return;
    }
           
    char oldVal[50], newVal[50];    // logs before  the actual update
    sprintf(oldVal, "%d,%d", oldPid, oldZid);
    sprintf(newVal, "%d,%d", newPid, newZid);
    writeLog("AccessBy", "mapping", newPid, oldVal, newVal, "Update");

    // update hash index
    pairIndexRemove(accessByIndex, oldPid, oldZid);
    a->permission_id = newPid;
    a->zone_id = newZid;
    pairIndexInsert(accessByIndex, a->permission_id, a->zone_id, a);

    printf("AccessBy updated.\n");
}

void updateUserPhone()
{
    int uid;
    char oldPhone[25], newPhone[25];

    printf("User ID: ");
    scanf("%d", &uid);
    CLEAR_BUFFER;

    printf("Old Phone: ");
    readLine(oldPhone, sizeof(oldPhone));

    UserPhone* t = findUserPhone(uid, oldPhone);
    if (!t) return;

    printf("New Phone: ");
    readLine(newPhone, sizeof(newPhone));

    phoneIndexRemove(userPhoneIndex, uid, oldPhone);
    strcpy(t->phone, newPhone);
    phoneIndexInsert(userPhoneIndex, uid, newPhone, t);

    writeLog("UserPhones", "phone", uid, oldPhone, newPhone, "Update");

    printf("Phone updated.\n");
}

//delete
void deleteCompany() {
    int id; printf("Enter ID: ");
    scanf("%d", &id);

    Company *t = companyHead, *p = NULL;
    while (t) {
        if (t->company_id == id) {
            if (!p) companyHead = t->next;
            else p->next = t->next;

            intIndexRemove(companyIndex, id);

            free(t);
            printf(" company is deleted.\n");
             writeLog("Company", "company_id", id, "Exsists", "Delete", "Delete");
            return;
        }
        p = t; t = t->next;

    }
    printf("company not found\n");
      writeLog("Company", "company_id", id, "Not-Exsists", "Delete", "Delete");
}

void deleteUser() {
    int id; printf("Enter ID: ");
    scanf("%d", &id);

    User *t = userHead, *p = NULL;
    while (t) {
        if (t->user_id == id) {
            if (!p) userHead = t->next;
            else p->next = t->next;

            intIndexRemove(userIndex, id);

            free(t);
            printf(" user is deleted.\n");
             writeLog("Users", "user_id", id, "Exsists", "Delete", "Delete");
            return;
        }
     
        p = t; t = t->next;
    }
        writeLog("Users", "user_id", id, "Not-Exsists", "Delete", "Delete");

        printf(" Not found.\n");
}

void deleteVehicle()
{
    int id;
    printf("Enter Vehicle ID: ");
    scanf("%d", &id);

    Vehicle *t = vehicleHead, *p = NULL;

    while (t)
    {
        if (t->vehicle_id == id)
        {
            if (!p) vehicleHead = t->next;
            else p->next = t->next;

            intIndexRemove(vehiclePlateIndex, t->plate_number);

            free(t);
            printf("Vehicle deleted!\n");
            writeLog("Zone", "Zone_id", id, "Exsists", "Delete", "Delete");

            return;
        }
        p = t;
        t = t->next;
    }
    printf("Vehicle not found.\n");
    writeLog("Vehicle", "Vehicle_id", id, "Not-Exsists", "Delete", "Delete");

}

void deleteZone()
{
    int id;
    printf("Enter Zone ID: ");
    scanf("%d", &id);

    ParkingZone *t = zoneHead, *p = NULL;

    while (t)
    {
        if (t->zone_id == id)
        {
            if (!p) zoneHead = t->next;
            else p->next = t->next;

            intIndexRemove(zoneIndex, id);

            free(t);
            printf("Zone deleted!\n");
            writeLog("Zone", "Zone_id", id, "Exsists", "Delete", "Delete");

            return;
        }
        p = t;
        t = t->next;
    }
    writeLog("Zone", "Zone_id", id, "Not-Exsists", "Delete", "Delete");

    printf("Zone not found!\n");
}

void deleteSlot()
{
    int id;
    printf("Enter Slot ID: ");
    scanf("%d", &id);

    Slot *t = slotHead, *p = NULL;
    while (t)
    {
        if (t->slot_id == id)
        {
            if (!p) slotHead = t->next;
            else p->next = t->next;

            intIndexRemove(slotIndex, id);

            free(t);
            printf("Slot deleted.\n");
            writeLog("Slot", "slot_id", id, "Exsists", "Delete", "Delete");

            return;
        }
        p = t;
        t = t->next;
    }
    printf("Slot not found.\n");
    writeLog("Slot", "slot_id", id, "Not-Exsists", "Delete", "Delete");

}

void cancelReservation()
{
    int id;
    printf("Reservation ID to cancel: ");
    scanf("%d",&id);

    Reservation *r=reservationHead,*p=NULL;
    while(r)
    {
        if(r->reservation_id==id)
        {
            Slot* s = findSlotByID(r->slot_id);
            if(s) strcpy(s->availability_status,"Available");

            if(!p) reservationHead=r->next;
            else p->next=r->next;

            intIndexRemove(reservationIndex, id);

            free(r);
            printf("Reservation cancelled & slot freed.\n");
            writeLog("Reservations", "reservation_id", id, "Exsists", "Delete", "Delete");

            return;
        }
        p=r; r=r->next;
    }
    printf("Reservation not found.\n");
    writeLog("Reservations", "reservation_id", id, "Not-Exsists", "Delete", "Delete");
}

void deletePermission()
{
    int id;
    printf("Enter Permission ID: ");
    scanf("%d", &id);

    AccessPermission *t = permissionHead, *p = NULL;
    while (t)
    {
        if (t->permission_id == id)
        {
            if (!p) permissionHead = t->next;
            else p->next = t->next;

            intIndexRemove(permissionIndex, id);

            free(t);
            printf("Permission deleted.\n");
             writeLog("Permissions", "permissions_id", id, "Exsists", "Delete", "Delete");
            return;
        }
        p = t; t = t->next;
    }
    printf("Permission not found.\n");
     writeLog("Permissions", "permissions_id", id, "Not-Exsists", "Delete", "Delete");
}

void deleteAccessBy()
{
    int pid, zid;
    printf("Permission ID: ");
    scanf("%d", &pid);
    printf("Zone ID: ");
    scanf("%d", &zid);

    AccessBy *t = accessByHead, *p = NULL;
    while(t)
    {
        if(t->permission_id == pid && t->zone_id == zid)
        {
            if(!p) accessByHead = t->next;
            else p->next = t->next;

            pairIndexRemove(accessByIndex, pid, zid);

            free(t);
            printf("AccessBy deleted.\n");
        writeLog("AccessBy","permission_id+zone_id",pid,"Exisits","Delete","Delete");
            return;
        }
        p = t; t = t->next;
    }
    printf("Mapping not found.\n");
        writeLog("AccessBy","permission_id+zone_id",pid,"Not-Exisits","Delete","Delete");

}

void deleteUserPhone()
{
    int uid;
    char phone[25];

    printf("User ID: ");
    scanf("%d", &uid);
    CLEAR_BUFFER;

    printf("Phone: ");
    readLine(phone, sizeof(phone));

    UserPhone *t = userPhoneHead, *p = NULL;
    while(t)
    {
        if(t->user_id == uid && strcmp(t->phone, phone) == 0)
        {
            if(!p) userPhoneHead = t->next;
            else p->next = t->next;

            phoneIndexRemove(userPhoneIndex, uid, phone);

            free(t);
            printf("Phone deleted.\n");
            writeLog("UserPhones","user_id+phone",uid,phone,"Delete","Delete");

            return;
        }
        p = t; t = t->next;
    }
    printf("Phone record not found.\n");
    writeLog("UserPhones","user_id+phone",uid,phone,"Delete","Delete");
}

//simulate threads 
typedef struct {
    int  tid;
    char table;   // R Reservation | V Vehicle
    char op;      // R, V, C, U, D

    // Reservation
    int  reservation_id;
    int  user_id;
    int  slot_id;
    char start_time[40];
    char end_time[40];
    char purpose[100];

    // Vehicle
    int  vehicle_id;
    int  plate_number;
    char brand[50];
    char color[50];
    int  owner_user_id;

} SimTx; 



//simulation functions: Reservation table
void sim_select_all_reservations()
{
    reservation_lock('r');

    Reservation* r = reservationHead;
    while (r)
    {
        printf("[T%d] RES %d | User %d | Slot %d | %s → %s | %s\n",
               CURRENT_TID, r->reservation_id, r->user_id,
               r->slot_id, r->start_time, r->end_time, r->status);
        r = r->next;
    }

    writeLog("Reservations","All_selection",
             CURRENT_TID,"-","select_all","select_reservation_sim");

    reservation_unlock('r');
}
void sim_select_reservation_by_id(int rid)
{
    reservation_lock('r');

    Reservation* r = findReservationByID(rid);

    if(!r){
          printf("[T%d] error!: Reservation %d not found.\n",
               CURRENT_TID, rid);
    }
    writeLog("Reservations","reservation_id", rid, r ? "FOUND" : "NOT_Found","select_by_id","select_reservation_sim_byid");

    reservation_unlock('r');
}
void sim_insert_reservation(SimTx* t)
{
    reservation_lock('w');

    if (findReservationByID(t->reservation_id))
    {
        printf("[T%d] ERROR: Reservation %d already exists.\n",CURRENT_TID, t->reservation_id);

        writeLog("Reservations","reservation_id", t->reservation_id,"Exsists","Rejcted","add_reservation_sim");
        reservation_unlock('w');
        return;
    }

    User* u = findUserByID(t->user_id);
    if (!u)
    {
        printf("[T%d] ERROR: User %d not found. Reservation rejected.\n", CURRENT_TID, t->user_id);

        writeLog("Reservations","user_id", t->user_id,"Not_found","Rejcted","find_userById_sim");
        reservation_unlock('w');
        return;
    }

    Slot* s = findSlotByID(t->slot_id);
    if (!s)
    {
        printf("[T%d] ERROR: Slot %d not found. Reservation rejected.\n", CURRENT_TID, t->slot_id);

        writeLog("Reservations","slot_id", t->slot_id,"Not_Found","Rejected","selectSlotBy_id_sim");
        reservation_unlock('w');
        return;
    }

    if (strcmp(s->availability_status,"Available") != 0)
    {
        printf("[T%d] ERROR: Slot %d is not available.\n",CURRENT_TID, t->slot_id);

        writeLog("Reservations","slot_id", t->slot_id,"Not_Available","Rejected","add_reservation_sim");
        reservation_unlock('w');
        return;
    }

    Reservation* r = malloc(sizeof(Reservation));
    r->reservation_id = t->reservation_id;
    r->user_id = t->user_id;
    r->slot_id = t->slot_id;
    strcpy(r->start_time, t->start_time);
    strcpy(r->end_time, t->end_time);
    strcpy(r->purpose, t->purpose);
    strcpy(r->status, "Active");

    strcpy(s->availability_status,"Reserved");

    r->next = reservationHead;
    reservationHead = r;
    intIndexInsert(reservationIndex, r->reservation_id, r);

    printf("[T%d] Reservation %d inserted successfully.\n",CURRENT_TID, r->reservation_id);

    writeLog("Reservations","reservation_id",r->reservation_id,"NULL","Added","add_reservation_sim");

    reservation_unlock('w');
}
void sim_update_reservation(SimTx* t)
{
    reservation_lock('w');

    Reservation* r = findReservationByID(t->reservation_id);
    if (!r)
    {
        printf("[T%d] ERROR: Reservation %d not found. Update rejected.\n",CURRENT_TID, t->reservation_id);

        writeLog("Reservations","reservation_id",t->reservation_id,"Not_Found","Rejected","Sim_Update");
        reservation_unlock('w');
        return;
    }

    strcpy(r->end_time, t->end_time);
    strcpy(r->purpose, t->purpose);

    printf("[T%d] Reservation %d updated successfully.\n",CURRENT_TID, t->reservation_id);

    writeLog("Reservations","reservation_id",t->reservation_id,"OLd values","Updated","Sim_Update");

    reservation_unlock('w');
}
void sim_delete_reservation(int rid)
{
    reservation_lock('w');

    Reservation *r = reservationHead, *p = NULL;
    while (r)
    {
        if (r->reservation_id == rid)
        {
            Slot* s = findSlotByID(r->slot_id);
            if (s) strcpy(s->availability_status,"Available");

            if (!p) reservationHead = r->next;
            else p->next = r->next;

            intIndexRemove(reservationIndex, rid);
            free(r);

            printf("[T%d] Reservation %d deleted.\n", CURRENT_TID, rid);

            writeLog("Reservations","reservation_id", rid,"Exsists","Deleted","Sim_Delete");

            reservation_unlock('w');
            return;
        }
        p = r;
        r = r->next;
    }

    printf("[T%d] ERROR: Reservation %d not found.\n",CURRENT_TID, rid);

    writeLog("Reservations","reservation_id",rid,"Not_Found","No_Action","Sim_Delete");

    reservation_unlock('w');
}

//simulation functions: vehicle table 
void sim_select_all_vehicles()
{
    vehicle_lock();

    Vehicle* v = vehicleHead;
    while (v)
    {
        printf("[T%d] Vehicle %d | Plate %d | %s | %s | User %d\n", CURRENT_TID, v->vehicle_id, v->plate_number, v->brand, v->color, v->user_id); v = v->next;
    }

    writeLog("Vehicles","select_all",CURRENT_TID,"-","Select_all","Sim_Select");

    vehicle_unlock();
}

void sim_select_vehicle_by_plate(int plate)
{
    vehicle_lock();

    Vehicle* v = findVehicleByPlate(plate);
 if (!v){
        printf("[T%d] error: Vehicle with plate %d not found.\n",CURRENT_TID, plate);
    }
    writeLog("Vehicles","plate_number",plate,v ? "Found" : "NOT_Found","Select_by_plate","Sim_Select");

    vehicle_unlock();
}
void sim_insert_vehicle(SimTx* t)
{
    vehicle_lock();

    if (findVehicleByPlate(t->plate_number))
    {
        printf("[T%d] ERROR: Plate %d already exists.\n",CURRENT_TID, t->plate_number);

        writeLog("Vehicles","plate_number", t->plate_number,"Duplicated","Rejected","add_vhehicle_sim");
        vehicle_unlock();
        return;
    }

    if (!findUserByID(t->owner_user_id))
    {
        printf("[T%d] ERROR: Owner user %d not found. Vehicle rejected.\n",CURRENT_TID, t->owner_user_id);

        writeLog("Vehicles","user_id",t->owner_user_id,"Not_Found","Rejected","Sim_add");
        vehicle_unlock();
        return;
    }

    Vehicle* v = malloc(sizeof(Vehicle));
    v->vehicle_id = t->vehicle_id;
    v->plate_number = t->plate_number;
    strcpy(v->brand, t->brand);
    strcpy(v->color, t->color);
    v->user_id = t->owner_user_id;

    v->next = vehicleHead;
    vehicleHead = v;
    intIndexInsert(vehiclePlateIndex, v->plate_number, v);

    printf("[T%d] Vehicle with plate %d added successfully.\n",CURRENT_TID, t->plate_number);

    writeLog("Vehicles","plate_number", t->plate_number,"NULL","Added","Sim_add");

    vehicle_unlock();
}
void sim_update_vehicle(SimTx* t)
{
    vehicle_lock();

    Vehicle* v = findVehicleByPlate(t->plate_number);
    if (!v)
    {
        printf("[T%d] ERROR: Vehicle with plate %d not found.\n",CURRENT_TID, t->plate_number);

        writeLog("Vehicles","plate_number",t->plate_number,"Not_Found","Rejected","Sim_Update");
        vehicle_unlock();
        return;
    }

    strcpy(v->brand, t->brand);
    strcpy(v->color, t->color);

    printf("[T%d] Vehicle with plate %d updated.\n",CURRENT_TID, t->plate_number);

    writeLog("Vehicles","plate_number",t->plate_number,"Old-values","Updated","Sim-Update");

    vehicle_unlock();
}
void sim_delete_vehicle(int plate)
{
    vehicle_lock();

    Vehicle *v = vehicleHead, *p = NULL;
    while (v)
    {
        if (v->plate_number == plate)
        {
            if (!p) vehicleHead = v->next;
            else p->next = v->next;

            intIndexRemove(vehiclePlateIndex, plate);
            free(v);

            printf("[T%d] Vehicle with plate %d deleted.\n", CURRENT_TID, plate);

            writeLog("Vehicles","plate_number", plate,"Exsists","Deleted","Sim_Delete");

            vehicle_unlock();
            return;
        }
        p = v;
        v = v->next;
    }

    printf("[T%d] ERROR: Vehicle with plate %d not found.\n",CURRENT_TID, plate);

    writeLog("Vehicles","plate_number",plate,"Not_Found","NO_Action","Sim_Delete");

    vehicle_unlock();
}

// function: simulation : simulationthread 
void* simulation_thread(void* arg)
{
    SimTx* t = (SimTx*)arg;
    CURRENT_TID = t->tid;

    printf("User %d: %s %s. Requested.\n",
           t->tid,
           (t->op=='R' ? "select" :
            t->op=='V' ? "select-by-id" :
            t->op=='C' ? "insert" :
            t->op=='U' ? "update" :
            t->op=='D' ? "delete" : "unknown"),
           (t->table=='R' ? "reservations" : "vehicles"));

    writeLog("Transaction","Thread", t->tid,"Ideal","Begin","Thread_Begin");

    if (t->table == 'R')
    {
        if (t->op=='R') sim_select_all_reservations();
        else if (t->op=='V') sim_select_reservation_by_id(t->reservation_id);
        else if (t->op=='C') sim_insert_reservation(t);
        else if (t->op=='U') sim_update_reservation(t);
        else if (t->op=='D') sim_delete_reservation(t->reservation_id);
    }
    else if (t->table == 'V')
    {
        if (t->op=='R') sim_select_all_vehicles();
        else if (t->op=='V') sim_select_vehicle_by_plate(t->plate_number);
        else if (t->op=='C') sim_insert_vehicle(t);
        else if (t->op=='U') sim_update_vehicle(t);
        else if (t->op=='D') sim_delete_vehicle(t->plate_number);
    }
    writeLog("Transaction","Thread",t->tid,"Running","Commiting","Thread_commit");

    return NULL;
}

//date parsing --> helper 

bool parseDateTime(const char *str, time_t *out)
{
    int Y,M,D,h,m;
    if (sscanf(str, "%d-%d-%d %d:%d", &Y,&M,&D,&h,&m) != 5) return false;

    struct tm t;
    memset(&t, 0, sizeof(t));
    t.tm_year = Y - 1900;
    t.tm_mon  = M - 1;
    t.tm_mday = D;
    t.tm_hour = h;
    t.tm_min  = m;
    return (*out = mktime(&t)) != -1;
}
void normalizeDateTime(char *dst, const char *src)
{
    int d, m, y, h, min;

 
    if (sscanf(src, "%d/%d/%d %d:%d", &d, &m, &y, &h, &min) == 5)
    {
        sprintf(dst, "%04d-%02d-%02d %02d:%02d", y, m, d, h, min);
        return;
    }

    strcpy(dst, src);
}


bool overlaps(time_t s1, time_t e1, time_t s2, time_t e2)
{
    return (s1 < e2 && e1 > s2);
}

//save to csv
void save_companies_csv() {
    FILE* fp = fopen("companies.csv", "w");
    fprintf(fp, "company_id,name,company_type,location\n");

    Company* t = companyHead;
    while (t) {
        fprintf(fp, "%d,%s,%s,%s\n",
                t->company_id, t->name,
                t->company_type, t->location);
        t = t->next;
    }
    fclose(fp);
}

void save_users_csv() {
    FILE* fp = fopen("users.csv", "w");
    fprintf(fp,
        "user_id,first_name,last_name,email,location,tenant_type,password,company_id,permission_id\n");

    User* t = userHead;
    while (t) {
        fprintf(fp, "%d,%s,%s,%s,%s,%s,%s,%d,%d\n",
                t->user_id, t->first_name,
                t->last_name, t->email,
                t->location, t->tenant_type,
                t->password, t->company_id,
                t->permission_id);
        t = t->next;
    }
    fclose(fp);
}
void save_vehicles_csv()
{
    FILE* fp = fopen("vehicles.csv", "w");
    if (!fp)
    {
        perror("Failed to open vehicles.csv");
        return;
    }

    fprintf(fp, "vehicle_id,plate_number,brand,color,user_id\n");

    Vehicle* t = vehicleHead;
    while (t)
    {
        fprintf(fp, "%d,%d,%s,%s,%d\n",
                t->vehicle_id, t->plate_number,
                t->brand, t->color, t->user_id);
        t = t->next;
    }

    fclose(fp);
}


void save_zones_csv()
{
    FILE* fp = fopen("parking_zones.csv", "w");
    fprintf(fp, "zone_id,gate_number,location\n");

    ParkingZone* z = zoneHead;
    while (z)
    {
        fprintf(fp, "%d,%s,%s\n", z->zone_id, z->gate_number, z->location);
        z = z->next;
    }
    fclose(fp);
}

void save_slots_csv()
{
    FILE* fp = fopen("slots.csv", "w");
    fprintf(fp, "slot_id,slot_number,availability_status,slot_type,zone_id\n");

    Slot* s = slotHead;
    while (s)
    {
        fprintf(fp, "%d,%s,%s,%s,%d\n",
                s->slot_id, s->slot_number,
                s->availability_status, s->slot_type, s->zone_id);
        s = s->next;
    }
    fclose(fp);
}

void save_reservations_csv()
{
    FILE* fp=fopen("reservations.csv","w");
    fprintf(fp,"reservation_id,start_time,end_time,status,purpose,user_id,slot_id\n");

    Reservation* r=reservationHead;
    while(r)
    {
        fprintf(fp,"%d,%s,%s,%s,%s,%d,%d\n",
        r->reservation_id,r->start_time,r->end_time,
        r->status,r->purpose,r->user_id,r->slot_id);
        r=r->next;
    }
    fclose(fp);
}

void save_permissions_csv()
{
    FILE* fp = fopen("permissions.csv", "w");
    fprintf(fp, "permission_id,notes\n");

    AccessPermission* p = permissionHead;
    while (p)
    {
        fprintf(fp, "%d,%s\n", p->permission_id, p->notes);
        p = p->next;
    }
    fclose(fp);
}

void save_accessby_csv()
{
    FILE* fp = fopen("access_by.csv", "w");
    fprintf(fp, "permission_id,zone_id\n");

    AccessBy* a = accessByHead;
    while(a)
    {
        fprintf(fp, "%d,%d\n", a->permission_id, a->zone_id);
        a = a->next;
    }
    fclose(fp);
}

void save_userphones_csv()
{
    FILE* fp = fopen("user_phones.csv", "w");
    fprintf(fp, "user_id,phone\n");

    UserPhone* t = userPhoneHead;
    while(t)
    {
        fprintf(fp, "%d,%s\n", t->user_id, t->phone);
        t = t->next;
    }
    fclose(fp);
}

//load to csv and build indexes 
void load_companies_csv() {
    companyHead = NULL;

    FILE* fp = fopen("companies.csv", "r");
    if (!fp) {
        printf(" companies.csv not found!\n");
        return;
    }

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp); 

    while (fgets(line, sizeof(line), fp)) {
        Company* c = (Company*)malloc(sizeof(Company));

        if (sscanf(line, "%d,%99[^,],%49[^,],%99[^,]",
                   &c->company_id, c->name,
                   c->company_type, c->location) == 4) {
            c->next = companyHead; //insert to linkedlist 
            companyHead = c;
            intIndexInsert(companyIndex, c->company_id, c);
        } else free(c);
    }
    fclose(fp);
    printf(" Companies loaded from CSV.\n");
}

void load_users_csv() {
    userHead = NULL;

    FILE* fp = fopen("users.csv", "r");
    if (!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while (fgets(line, sizeof(line), fp)) {
        User* u = (User*)malloc(sizeof(User));

        if (sscanf(line,
                   "%d,%49[^,],%49[^,],%99[^,],%99[^,],%49[^,],%99[^,],%d,%d",
                   &u->user_id, u->first_name,
                   u->last_name, u->email,
                   u->location, u->tenant_type,
                   u->password, &u->company_id,
                   &u->permission_id) == 9) {
            u->next = userHead;
            userHead = u;
            intIndexInsert(userIndex, u->user_id, u);
        } else free(u);
    }
    fclose(fp);
    printf(" Users loaded from CSV.\n");
}

void load_vehicles_csv()
{
    vehicleHead = NULL;

    FILE* fp = fopen("vehicles.csv", "r");
    if (!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while (fgets(line, sizeof(line), fp))
    {
        Vehicle* v = (Vehicle*)malloc(sizeof(Vehicle));
       if (sscanf(line, "%d,%d,%49[^,],%49[^,],%d",
           &v->vehicle_id, &v->plate_number, v->brand, v->color, &v->user_id) == 5)
        {
            v->next = vehicleHead;
            vehicleHead = v;
            intIndexInsert(vehiclePlateIndex, v->plate_number, v);
        }
        else free(v);
    }
    fclose(fp);
    printf(" vehicles loaded from CSV.\n");
}

void load_zones_csv()
{
    zoneHead = NULL;
    FILE* fp = fopen("parking_zones.csv", "r");
    if (!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while (fgets(line, sizeof(line), fp))
    {
        ParkingZone* z = (ParkingZone*)malloc(sizeof(ParkingZone));
        if (sscanf(line, "%d,%49[^,],%19[^,]", &z->zone_id, z->gate_number, z->location) == 3)
        {
            z->next = zoneHead;
            zoneHead = z;
            intIndexInsert(zoneIndex, z->zone_id, z);
        }
        else free(z);
    }
    fclose(fp);
    printf(" Zones loaded from CSV.\n");
}

void load_slots_csv()
{
    slotHead = NULL;
    FILE* fp = fopen("slots.csv", "r");
    if (!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while (fgets(line, sizeof(line), fp))
    {
        Slot* s = (Slot*)malloc(sizeof(Slot));
        if (sscanf(line, "%d,%19[^,],%19[^,],%49[^,],%d",
                   &s->slot_id, s->slot_number,
                   s->availability_status, s->slot_type,
                   &s->zone_id) == 5)
        {
            s->next = slotHead;
            slotHead = s;
            intIndexInsert(slotIndex, s->slot_id, s);
        }
        else free(s);
    }
    fclose(fp);
    printf(" slots loaded from CSV.\n");
}

void load_reservations_csv()
{
    reservationHead = NULL;

    FILE *fp = fopen("reservations.csv", "r");
    if (!fp)
    {
        printf(" reservations.csv not found!\n");
        return;
    }

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp); // header
 

    while (fgets(line, sizeof(line), fp))
    {
        Reservation *r = malloc(sizeof(Reservation));
        memset(r, 0, sizeof(Reservation));

        char rawStart[40], rawEnd[40];
        if (sscanf(line, "%d,%39[^,],%39[^,],%19[^,],%99[^,],%d,%d",
           &r->reservation_id,
           rawStart,
           rawEnd,
           r->status,
           r->purpose,
           &r->user_id,
           &r->slot_id) != 7)
        {
            free(r);
            continue;
        }


        normalizeDateTime(r->start_time, rawStart);
        normalizeDateTime(r->end_time, rawEnd);

        r->next = reservationHead;
        reservationHead = r;

        intIndexInsert(reservationIndex, r->reservation_id, r);
    }

    fclose(fp);
    printf(" reservations loaded from CSV.\n");
}


void load_permissions_csv()
{
    permissionHead = NULL;
    FILE* fp = fopen("permissions.csv", "r");
    if (!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while (fgets(line, sizeof(line), fp))
    {
        AccessPermission* p = (AccessPermission*)malloc(sizeof(AccessPermission));
        if (sscanf(line, "%d,%254[^\n]", &p->permission_id, p->notes) == 2)
        {
            p->next = permissionHead;
            permissionHead = p;
            intIndexInsert(permissionIndex, p->permission_id, p);
        }
        else free(p);
    }
    fclose(fp);
    printf(" permissions loaded from CSV.\n");
}

void load_userphones_csv()
{
    userPhoneHead = NULL;
    FILE* fp = fopen("user_phones.csv", "r");
    if(!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while(fgets(line, sizeof(line), fp))
    {
        UserPhone* t = (UserPhone*)malloc(sizeof(UserPhone));
        if(sscanf(line, "%d,%24[^,\n]", &t->user_id, t->phone) == 2)
        {
            t->next = userPhoneHead;
            userPhoneHead = t;
            phoneIndexInsert(userPhoneIndex, t->user_id, t->phone, t);
        }
        else free(t);
    }
    fclose(fp);
    printf(" user_phones loaded from CSV.\n");
}

void load_accessby_csv()
{
    accessByHead = NULL;
    FILE* fp = fopen("access_by.csv", "r");
    if(!fp) return;

    char line[BUFFER_SIZE];
    fgets(line, sizeof(line), fp);

    while(fgets(line, sizeof(line), fp))
    {
        AccessBy* a = (AccessBy*)malloc(sizeof(AccessBy));
        if(sscanf(line, "%d,%d", &a->permission_id, &a->zone_id) == 2)
        {
            a->next = accessByHead;
            accessByHead = a;
            pairIndexInsert(accessByIndex, a->permission_id, a->zone_id, a);
        }
        else free(a);
    }
    fclose(fp);
}


//menues
void companyMenu() {
    int c;
    do {
        printf("\n--- COMPANY MENU ---\n");
        printf("1. Add Company\n");
        printf("2. View Companies\n");
        printf("3. View Company by ID\n");
        printf("4. Update Company\n");
        printf("5. Delete Company\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c) {
            case 1: 
            addCompany(); 
            save_companies_csv(); 
            break;
            case 2: 
            listCompanies(); 
            break;
            case 3: 
            viewCompany(); 
            break;
            case 4: 
            updateCompany(); 
            save_companies_csv();
             break;
            case 5: 
            deleteCompany(); 
            save_companies_csv(); 
            break;
        }
    } while (c != 0);
}

void userMenu() {
    int c;
    do {
        printf("\n--- USER MENU ---\n");
        printf("1. Add User\n");
        printf("2. View Users\n");
        printf("3. Update User\n");
        printf("4. Delete User\n");
        printf("5. View User by ID\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c) {
            case 1: 
            addUser(); 
            save_users_csv(); 
            break;
            case 2: 
            listUsers(); 
            break;
            case 3: 
            updateUser(); 
            save_users_csv(); 
            break;
            case 4: 
            deleteUser(); 
            save_users_csv(); 
            break;
            case 5: 
            viewUserByID(); 
            break;
        }
    } while (c != 0);
}

void vehicleMenu()
{
    int c;
    do {
        printf("\n--- VEHICLE MENU ---\n");
        printf("1. Add Vehicle\n");
        printf("2. List Vehicles\n");
        printf("3. View Vehicle by plate number\n");
        printf("4. Update Vehicle\n");
        printf("5. Delete Vehicle\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c)
        {
            case 1: 
            addVehicle(); 
            save_vehicles_csv(); 
            break;
            case 2: 
            listVehicles(); 
            break;
            case 3: 
            viewVehicle(); 
            break;
            case 4: 
            updateVehicle(); 
            save_vehicles_csv(); 
            break;
            case 5: 
            deleteVehicle(); 
            save_vehicles_csv(); 
            break;
        }
    } while (c != 0);
}

void zoneMenu()
{
    int c;
    do {
        printf("\n--- PARKING ZONE MENU ---\n");
        printf("1. Add Zone\n");
        printf("2. List Zones\n");
        printf("3. View Zone by ID\n");
        printf("4. Update Zone\n");
        printf("5. Delete Zone\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c)
        {
            case 1: 
            addZone(); 
            save_zones_csv(); 
            break;
            case 2: 
            listZones(); 
            break;
            case 3: 
            viewZone(); 
            break;
            case 4: 
            updateZone(); 
            save_zones_csv(); 
            break;
            case 5: 
            deleteZone(); 
            save_zones_csv(); 
            break;
        }
    } while (c != 0);
}

void slotMenu()
{
    int c;
    do {
        printf("\n--- SLOT MENU ---\n");
        printf("1. Add Slot\n");
        printf("2. List Slots\n");
        printf("3. View Slots by Zone\n");
        printf("4. Update Slot\n");
        printf("5. Delete Slot\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c)
        {
            case 1: 
            addSlot(); 
            save_slots_csv(); 
            break;
            case 2: 
            listSlots(); 
            break;
            case 3: 
            listSlotsByZone(); 
            break;
            case 4: 
            updateSlot(); 
            save_slots_csv();
             break;
            case 5: 
            deleteSlot(); 
            save_slots_csv(); 
            break;
        }
    } while (c != 0);
}

void reservationMenu()
{
    int c;
    do {
        printf("\n--- RESERVATION MENU ---\n");
        printf("1. Add Reservation\n");
        printf("2. List Reservations\n");
        printf("3. View Reservation by ID\n");
        printf("4. Update Reservation\n");
        printf("5. Delete Reservation\n");

        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c)
        {
            case 1: 
            addReservation(); 
            save_reservations_csv(); 
            break;
            case 2: 
            listReservations(); 
            break;
            case 3: 
            viewReservationByID(); 
            break;
            case 4: 
            updateReservation(); 
            save_reservations_csv(); 
            break;
            case 5: 
            cancelReservation(); 
            save_reservations_csv(); 
            break;

        }
    } while (c != 0);
}

void permissionMenu()
{
    int c;
    do {
        printf("\n--- ACCESS PERMISSION MENU ---\n");
        printf("1. Add Permission\n");
        printf("2. List Permissions\n");
        printf("3. Update Permission\n");
        printf("4. Delete Permission\n");
        printf("5. View Permission by ID\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d", &c);

        switch (c)
        {
            case 1: 
            addPermission(); 
            save_permissions_csv(); 
            break;
            case 2: 
            listPermissions(); 
            break;
            case 3:
             updatePermission(); 
             save_permissions_csv();
              break;
            case 4: 
            deletePermission(); 
            save_permissions_csv(); 
            break;
            case 5:
            viewPermissionByID(); 
            break;
        }
    } while (c != 0);
}

void accessByMenu()
{
    int c;
    do{
        printf("\n--- ACCESS BY MENU  ---\n");
        printf("1. Add Access Mapping\n");
        printf("2. List Access Mappings\n");
        printf("3. Update Access Mapping\n");
        printf("4. Delete Access Mapping\n");
        printf("5. View Access Mapping\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d",&c);

        switch(c)
        {
            case 1: 
            addAccessBy(); 
            save_accessby_csv(); 
            break;
            case 2: 
            listAccessBy(); 
            break;
            case 3: 
            updateAccessBy(); 
            save_accessby_csv(); 
            break;
            case 4: 
            deleteAccessBy(); 
            save_accessby_csv(); 
            break;
            case 5: 
            viewAccessBy(); 
            break;

        }
    }while(c!=0);
}

void userPhoneMenu()
{
    int c;
    do{
        printf("\n--- USER PHONES MENU (M:M) ---\n");
        printf("1. Add Phone\n");
        printf("2. List All Phones\n");
        printf("3. List Phones by User\n");
        printf("4. Update Phone\n");
        printf("5. Delete Phone\n");
        printf("0. Back\n");
        printf("Choice: ");
        scanf("%d",&c);

        switch(c)
        {
            case 1: 
            addUserPhone(); 
            save_userphones_csv(); 
            break;
            case 2: 
            listUserPhones(); 
            break;
            case 3: 
            listPhonesByUser(); 
            break;
            case 4: 
            updateUserPhone(); 
            save_userphones_csv(); 
            break;
            case 5: 
            deleteUserPhone(); 
            save_userphones_csv(); 
            break;
        }
    }while(c!=0);
}

void mainMenu() {
    int choice;
    do {
        printf("\n------PARKING RESERVATION SYSTEM-------\n");
        printf("1. Manage Companies\n");
        printf("2. Manage Users\n");
        printf("3. Manage Vehicles\n");
        printf("4. Manage Parking Zones\n");
        printf("5. Manage Slots\n");
        printf("6. Manage Reservations\n");
        printf("7. Manage Access Permissions\n");
        printf("8. Manage Access_by_Permissions\n");
        printf("9. Manage User_phones\n");
        printf("10.Simulate Concurrency\n");
        printf("0. Exit\n");
        printf("----------------------------\n");
        printf("Enter your choice: ");
        scanf("%d", &choice);

        switch (choice) {
            case 1: 
            companyMenu(); 
            break;
            case 2: 
            userMenu(); 
            break;
            case 3: 
            vehicleMenu(); 
            break;
            case 4: 
            zoneMenu(); 
            break;
            case 5: 
            slotMenu(); 
            break;
            case 6: 
            reservationMenu(); 
            break;
            case 7: 
            permissionMenu(); 
            break;
            case 8: 
            accessByMenu(); 
            break;
            case 9: 
            userPhoneMenu(); 
            break;
case 10:
{
    int n;
    printf("How many concurrent users? ");
    scanf("%d",&n);
    if(n<1||n>MAX_TX) break;

   SimTx script[MAX_TX] = {      //threadid, table, op, opId, seckey, 3key, fname or plate, starttime,  purpose, company/userid, 


 {1,'R','R', 0,0,0,"","","",0,0,"","",0}, //SELECT ALL

 {2,'R','V', 1102,0,0,"","","",0,0,"","",0},

 {3,'R','U', 151,0,0,"","2026-01-16 18:00","Extended Visit",0,0,"","",0},//update 

 {4,'V','C', 0,0,0,"","","",99,8888,"Toyota","White",1200},

 {5,'V','U', 0,0,0,"","","",0,8888,"BMW","Black",1200},

 {6,'R','D', 148,0,0,"","","",0,0,"","",0}, //delete reservation

 {7,'R','U', 151,0,0,"","2026-01-16 19:00","Second Update Attempt",0,0,"","",0} //update reservation


     // ---------------RUN IN ORAL -----------------------------

     /*
    {8,  'V', 'R', 0, 0, 0, "", "", "", 0, 0, "", "", 0},          // READ all vehicles
    {9,  'V', 'D', 0, 0, 0, "", "", "", 0, 59057568, "", "", 0},   // DELETE vehicle with plate

    
    {12, 'R', 'C', 1019, 0, 0, "", "2026-01-21 09:00", "Conflict Insert", 1234, 21, "", "", 0}, // INSERT reservation
    {13, 'R', 'D', 1014, 0, 0, "", "", "", 0, 0, "", "", 0}, // DELETE another reservation
    {14, 'R', 'R', 0, 0, 0, "", "", "", 0, 0, "", "", 0},    // SELECT all reservations

    {15, 'R', 'U', 1018, 0, 0, "", "2026-01-22 17:00", "Update A", 0, 0, "", "", 0} //update on the same reservation 

    {16, 'R', 'C', 1020, 0, 0, "", "2026-01-22 19:00", "SimInsert", 1200, 22, "", "", 0}, //  INSERT and DELETE on same reservation ID 1020
    {17, 'R', 'D', 1020, 0, 0, "", "", "", 0, 0, "", "", 0},

*/
};
    pthread_t th[MAX_TX];

    printf("\n----  Table Concurrency Simulation ----\n");

    for(int i=0;i<n;i++)
    pthread_create(&th[i], NULL, simulation_thread, &script[i]);
    for(int i=0;i<n;i++)
        pthread_join(th[i],NULL);

    printf("---- End Simulation ----\n");
    break;
}
case 0:
    printf("Saving data...\n");
    save_reservations_csv();
    save_accessby_csv();
    save_companies_csv();
    save_permissions_csv();
    save_slots_csv();
    save_userphones_csv();
    save_users_csv();
    save_vehicles_csv();
    save_zones_csv();
    printf("Exiting...\n");
    return;

            break;
            default: 
            printf("Invalid choice!\n");
        }
    } 
    while (choice != 0);
}

int main() {
    initAllIndexes(); //reset hash tables indix to empty 
    load_accessby_csv();
    load_userphones_csv();
    load_permissions_csv();
    load_reservations_csv();
    load_slots_csv();
    load_zones_csv();
    load_vehicles_csv();
    load_companies_csv();
    load_users_csv();
    mainMenu();
    return 0;
}
