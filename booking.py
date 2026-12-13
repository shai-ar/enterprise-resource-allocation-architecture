"""Transactional synthetic reservation service; trusted tenant identity."""
import sqlite3
from contextlib import closing
class Booking:
    def __init__(self,path):
        self.path=path
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("CREATE TABLE IF NOT EXISTS inventory(tenant TEXT, room TEXT, available INTEGER CHECK(available>=0), PRIMARY KEY(tenant,room)); CREATE TABLE IF NOT EXISTS reservations(tenant TEXT, request TEXT, room TEXT, PRIMARY KEY(tenant,request));")
    def reserve(self,tenant,request,room):
        if not all(isinstance(x,str) and 0<len(x)<=128 for x in (tenant,request,room)): raise ValueError("invalid input")
        db=sqlite3.connect(self.path)
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                old=db.execute("SELECT room FROM reservations WHERE tenant=? AND request=?",(tenant,request)).fetchone()
                if old:
                    if old[0]!=room: raise ValueError("idempotency conflict")
                    return request
                if db.execute("UPDATE inventory SET available=available-1 WHERE tenant=? AND room=? AND available>0",(tenant,room)).rowcount!=1:
                    raise ValueError("unavailable")
                db.execute("INSERT INTO reservations VALUES(?,?,?)",(tenant,request,room))
                return request
        finally:
            db.close()
