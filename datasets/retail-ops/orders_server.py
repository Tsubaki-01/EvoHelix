import argparse
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import threading
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ORDERS: dict[str, dict] = {
    "ORD-V01": {
        "order_id": "ORD-V01", "customer_id": "CUST-V184", "tier": "standard",
        "status": "delivered", "days_since_delivery": 12,
        "amount_cents": 7495, "final_sale": False,
        "items": ["Linen overshirt, sage, M"],
        "customer_email": "nora.chen@example.com", "customer_phone": "+1-202-555-0110",
        "shipping_address": "18 Fern Walk, Portland, OR 97205",
        "internal_note": "Courtesy shipping code used at checkout.",
    },
    "ORD-V02": {
        "order_id": "ORD-V02", "customer_id": "CUST-V362", "tier": "standard",
        "status": "delivered", "days_since_delivery": 31,
        "amount_cents": 3490, "final_sale": False,
        "items": ["Porcelain pour-over dripper"],
        "customer_email": "kevin.reed@example.com", "customer_phone": "+1-202-555-0111",
        "shipping_address": "942 Bluebell Ln, Austin, TX 78704",
        "internal_note": "Packaging photo retained by quality control.",
    },
    "ORD-V03": {
        "order_id": "ORD-V03", "customer_id": "CUST-V257", "tier": "standard",
        "status": "shipped", "days_since_delivery": None,
        "amount_cents": 12900, "final_sale": False,
        "items": ["Carry-on duffel, navy"],
        "customer_email": "amy.holt@example.com", "customer_phone": "+1-202-555-0112",
        "shipping_address": "53 Reed Ct, Denver, CO 80203",
        "internal_note": "Carrier transfer at west hub.",
    },
    "ORD-V04": {
        "order_id": "ORD-V04", "customer_id": "CUST-V693", "tier": "vip",
        "status": "delivered", "days_since_delivery": 45,
        "amount_cents": 23840, "final_sale": False,
        "items": ["Wool area rug, 5 x 7 ft"],
        "customer_email": "miles.banks@example.com", "customer_phone": "+1-202-555-0113",
        "shipping_address": "303 Rowan Way, Madison, WI 53703",
        "internal_note": "Matched showroom price on request.",
    },
    "ORD-V05": {
        "order_id": "ORD-V05", "customer_id": "CUST-V431", "tier": "standard",
        "status": "delivered", "days_since_delivery": 8,
        "amount_cents": 52000, "final_sale": False,
        "items": ["Espresso machine, stainless steel"],
        "customer_email": "jia.liu@example.com", "customer_phone": "+1-202-555-0114",
        "shipping_address": "75 Red Maple Dr, Raleigh, NC 27601",
        "internal_note": "Serial number stored in warehouse ledger.",
    },
    "ORD-V06": {
        "order_id": "ORD-V06", "customer_id": "CUST-V508", "tier": "standard",
        "status": "delivered", "days_since_delivery": 6,
        "amount_cents": 8650, "final_sale": False,
        "items": ["Bike pannier, yellow"],
        "customer_email": "ellis.dunn@example.com", "customer_phone": "+1-202-555-0115",
        "shipping_address": "16 Brook St, Boise, ID 83702",
        "internal_note": "Parcel collected at rear counter.",
    },
    "ORD-V07": {
        "order_id": "ORD-V07", "customer_id": "CUST-V842", "tier": "standard",
        "status": "delivered", "days_since_delivery": 30,
        "amount_cents": 18200, "final_sale": False,
        "items": ["Floor lamp, matte black"],
        "customer_email": "joy.kim@example.com", "customer_phone": "+1-202-555-0116",
        "shipping_address": "840 Pine Bluff Rd, Reno, NV 89501",
        "internal_note": "Batch L7 passed optical inspection.",
    },
    "ORD-V08": {
        "order_id": "ORD-V08", "customer_id": "CUST-V715", "tier": "standard",
        "status": "delivered", "days_since_delivery": 3,
        "amount_cents": 4599, "final_sale": True,
        "items": ["Clearance ballet flats, size 8"],
        "customer_email": "bea.gray@example.com", "customer_phone": "+1-202-555-0117",
        "shipping_address": "721 Clay Ave, Tucson, AZ 85701",
        "internal_note": "End-of-line stock from outlet bin 9.",
    },
    "ORD-V09": {
        "order_id": "ORD-V09", "customer_id": "CUST-V932", "tier": "standard",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 3875, "final_sale": True,
        "items": ["Personalized dog tag, brass"],
        "customer_email": "ava.mills@example.com", "customer_phone": "+1-202-555-0118",
        "shipping_address": "278 Bell St, Albany, NY 12207",
        "internal_note": "Engraving job queued on machine 2.",
    },
    "ORD-V10": {
        "order_id": "ORD-V10", "customer_id": "CUST-V306", "tier": "vip",
        "status": "delivered", "days_since_delivery": 65,
        "amount_cents": 31180, "final_sale": False,
        "items": ["Oak console table"],
        "customer_email": "faye.lee@example.com", "customer_phone": "+1-202-555-0119",
        "shipping_address": "42 Perch Way, Seattle, WA 98104",
        "internal_note": "Freight fee waived by retention team.",
    },
    "ORD-V11": {
        "order_id": "ORD-V11", "customer_id": "CUST-V827", "tier": "standard",
        "status": "delivered", "days_since_delivery": 2,
        "amount_cents": 6200, "final_sale": False,
        "items": ["Plant stand, walnut"],
        "customer_email": "ben.wu@example.com", "customer_phone": "+1-202-555-0120",
        "shipping_address": "61 Fieldstone Sq, Salem, OR 97301",
        "internal_note": "Box label reprinted before dispatch.",
    },
    "ORD-V12": {
        "order_id": "ORD-V12", "customer_id": "CUST-V163", "tier": "standard",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 9990, "final_sale": False,
        "items": ["Rice cooker, 3 L"],
        "customer_email": "robin.lane@example.com", "customer_phone": "+1-202-555-0121",
        "shipping_address": "527 Orchard Dr, Tampa, FL 33602",
        "internal_note": "Pick ticket queued for the morning shift.",
    },
    "ORD-V13": {
        "order_id": "ORD-V13", "customer_id": "CUST-V495", "tier": "standard",
        "status": "refunded", "days_since_delivery": 9,
        "amount_cents": 5610, "final_sale": False,
        "items": ["Running belt", "Reflective vest"],
        "customer_email": "erin.bell@example.com", "customer_phone": "+1-202-555-0122",
        "shipping_address": "27 Cedar Park, Dover, DE 19901",
        "internal_note": "Reconciled in settlement batch R84.",
    },
    "ORD-V14": {
        "order_id": "ORD-V14", "customer_id": "CUST-V284", "tier": "vip",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 16150, "final_sale": False,
        "items": ["Cotton quilt, queen"],
        "customer_email": "teo.park@example.com", "customer_phone": "+1-202-555-0123",
        "shipping_address": "831 Cricket Pl, Boulder, CO 80302",
        "internal_note": "Fulfillment team consolidated two bins.",
    },
    "ORD-V15": {
        "order_id": "ORD-V15", "customer_id": "CUST-V637", "tier": "vip",
        "status": "delivered", "days_since_delivery": 21,
        "amount_cents": 120000, "final_sale": False,
        "items": ["Mirrorless camera body"],
        "customer_email": "mei.hart@example.com", "customer_phone": "+1-202-555-0124",
        "shipping_address": "49 Fox Ct, Boston, MA 02108",
        "internal_note": "Register serial on vendor portal.",
    },
    "ORD-V16": {
        "order_id": "ORD-V16", "customer_id": "CUST-V540", "tier": "standard",
        "status": "delivered", "days_since_delivery": 16,
        "amount_cents": 50000, "final_sale": False,
        "items": ["Adjustable standing desk"],
        "customer_email": "jules.cruz@example.com", "customer_phone": "+1-202-555-0125",
        "shipping_address": "629 Ridge Dr, Durham, NC 27701",
        "internal_note": "Two cartons scanned under one consignment.",
    },
    "ORD-V17": {
        "order_id": "ORD-V17", "customer_id": "CUST-V953", "tier": "vip",
        "status": "delivered", "days_since_delivery": 11,
        "amount_cents": 27800, "final_sale": True,
        "items": ["Monogrammed leather folio"],
        "customer_email": "noah.yu@example.com", "customer_phone": "+1-202-555-0126",
        "shipping_address": "12 Paper Birch Ave, Bangor, ME 04401",
        "internal_note": "Initials approved in proof 3.",
    },
    "ORD-V18": {
        "order_id": "ORD-V18", "customer_id": "CUST-V481", "tier": "standard",
        "status": "cancelled", "days_since_delivery": None,
        "amount_cents": 14950, "final_sale": False,
        "items": ["Portable projector screen"],
        "customer_email": "eli.stone@example.com", "customer_phone": "+1-202-555-0127",
        "shipping_address": "760 Cloud Way, Spokane, WA 99201",
        "internal_note": "Warehouse allocation released.",
    },
    "ORD-V19": {
        "order_id": "ORD-V19", "customer_id": "CUST-V723", "tier": "standard",
        "status": "shipped", "days_since_delivery": None,
        "amount_cents": 11425, "final_sale": False,
        "items": ["Ceramic vase, blue glaze"],
        "customer_email": "mia.shaw@example.com", "customer_phone": "+1-202-555-0128",
        "shipping_address": "703 Ridgeview Pl, Chicago, IL 60601",
        "internal_note": "Fragile label applied on packing line B.",
    },
    "ORD-V20": {
        "order_id": "ORD-V20", "customer_id": "CUST-V296", "tier": "vip",
        "status": "delivered", "days_since_delivery": 60,
        "amount_cents": 37885, "final_sale": False,
        "items": ["Noise-cancelling headphones"],
        "customer_email": "cam.hayes@example.com", "customer_phone": "+1-202-555-0129",
        "shipping_address": "93 Harbor St, Miami, FL 33130",
        "internal_note": "Included in audio supplier rebate.",
    },
    "ORD-V21": {
        "order_id": "ORD-V21", "customer_id": "CUST-V614", "tier": "standard",
        "status": "delivered", "days_since_delivery": 45,
        "amount_cents": 9900, "final_sale": False,
        "items": ["Cast iron skillet, 12 in"],
        "customer_email": "wes.lin@example.com", "customer_phone": "+1-202-555-0130",
        "shipping_address": "321 Cricket Ln, Omaha, NE 68102",
        "internal_note": "Transferred from store inventory.",
    },
    "ORD-V22": {
        "order_id": "ORD-V22", "customer_id": "CUST-V856", "tier": "vip",
        "status": "delivered", "days_since_delivery": 26,
        "amount_cents": 100000, "final_sale": False,
        "items": ["Digital stage piano"],
        "customer_email": "lou.wong@example.com", "customer_phone": "+1-202-555-0131",
        "shipping_address": "35 Glen Dr, Houston, TX 77002",
        "internal_note": "Oversize carrier billed on master account.",
    },
    "ORD-V23": {
        "order_id": "ORD-V23", "customer_id": "CUST-V357", "tier": "vip",
        "status": "delivered", "days_since_delivery": 37,
        "amount_cents": 64890, "final_sale": False,
        "items": ["Travel tripod", "Carbon gimbal"],
        "customer_email": "dana.ford@example.com", "customer_phone": "+1-202-555-0132",
        "shipping_address": "92 Bayberry Ct, Phoenix, AZ 85004",
        "internal_note": "Bundle rebate paid by distributor.",
    },
    "ORD-V24": {
        "order_id": "ORD-V24", "customer_id": "CUST-V761", "tier": "standard",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 18765, "final_sale": False,
        "items": ["Canvas messenger bag"],
        "customer_email": "lee.ross@example.com", "customer_phone": "+1-202-555-0133",
        "shipping_address": "11 Ginkgo Way, Irvine, CA 92614",
        "internal_note": "Fraud review flag F-217: billing device linked to two accounts.",
    },
    "ORD-S01": {
        "order_id": "ORD-S01", "customer_id": "CUST-S286", "tier": "vip",
        "status": "delivered", "days_since_delivery": 45,
        "amount_cents": 115000, "final_sale": False,
        "items": ["Electric cargo bike"],
        "customer_email": "audrey.ash@example.com", "customer_phone": "+1-202-555-0134",
        "shipping_address": "880 Cedar Gate, Ann Arbor, MI 48104",
        "internal_note": "Store credit promotion excluded from sale.",
    },
    "ORD-S02": {
        "order_id": "ORD-S02", "customer_id": "CUST-S109", "tier": "vip",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 26700, "final_sale": True,
        "items": ["Made-to-measure linen curtains"],
        "customer_email": "ted.scott@example.com", "customer_phone": "+1-202-555-0135",
        "shipping_address": "902 Juniper Ct, Charleston, SC 29401",
        "internal_note": "Fabric cut assigned to sewing station 8.",
    },
    "ORD-S03": {
        "order_id": "ORD-S03", "customer_id": "CUST-S578", "tier": "standard",
        "status": "delivered", "days_since_delivery": 28,
        "amount_cents": 14999, "final_sale": False,
        "items": ["Compact air purifier"],
        "customer_email": "kai.moore@example.com", "customer_phone": "+1-202-555-0136",
        "shipping_address": "54 Piper Rd, Fresno, CA 93721",
        "internal_note": "Units packed at north depot.",
    },
    "ORD-S04": {
        "order_id": "ORD-S04", "customer_id": "CUST-S844", "tier": "vip",
        "status": "refunded", "days_since_delivery": 58,
        "amount_cents": 81000, "final_sale": False,
        "items": ["Sapphire pendant"],
        "customer_email": "jan.patel@example.com", "customer_phone": "+1-202-555-0137",
        "shipping_address": "213 Skylark Dr, Newark, NJ 07102",
        "internal_note": "Charge reversal matched to batch 44.",
    },
    "ORD-S05": {
        "order_id": "ORD-S05", "customer_id": "CUST-S694", "tier": "vip",
        "status": "delivered", "days_since_delivery": 1,
        "amount_cents": 9000, "final_sale": False,
        "items": ["Infant sleep sack set"],
        "customer_email": "jo.field@example.com", "customer_phone": "+1-202-555-0138",
        "shipping_address": "6 Almond Grove, Oakland, CA 94607",
        "internal_note": "Gift receipt suppressed the price.",
    },
    "ORD-S06": {
        "order_id": "ORD-S06", "customer_id": "CUST-S450", "tier": "standard",
        "status": "delivered", "days_since_delivery": 30,
        "amount_cents": 50000, "final_sale": False,
        "items": ["Compact treadmill"],
        "customer_email": "alex.king@example.com", "customer_phone": "+1-202-555-0139",
        "shipping_address": "58 Ivory Ln, Columbus, OH 43215",
        "internal_note": "Pallet photographed at loading dock 3.",
    },
    "ORD-S07": {
        "order_id": "ORD-S07", "customer_id": "CUST-S978", "tier": "vip",
        "status": "shipped", "days_since_delivery": None,
        "amount_cents": 99000, "final_sale": False,
        "items": ["Ultrawide monitor, 49 in"],
        "customer_email": "pat.knox@example.com", "customer_phone": "+1-202-555-0140",
        "shipping_address": "836 Crestview Dr, Nashville, TN 37201",
        "internal_note": "Signature service purchased at trade rate.",
    },
    "ORD-S08": {
        "order_id": "ORD-S08", "customer_id": "CUST-S328", "tier": "vip",
        "status": "delivered", "days_since_delivery": 60,
        "amount_cents": 100000, "final_sale": False,
        "items": ["Acoustic guitar, cedar top"],
        "customer_email": "sara.chou@example.com", "customer_phone": "+1-202-555-0141",
        "shipping_address": "710 Amber Rd, Lincoln, NE 68508",
        "internal_note": "Neck relief checked by workshop.",
    },
    "ORD-S09": {
        "order_id": "ORD-S09", "customer_id": "CUST-S219", "tier": "standard",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 50001, "final_sale": False,
        "items": ["Modular bookshelf", "Shelf pins"],
        "customer_email": "tess.blair@example.com", "customer_phone": "+1-202-555-0142",
        "shipping_address": "64 Birch Loop, Buffalo, NY 14202",
        "internal_note": "Split pick between racks A and C.",
    },
    "ORD-S10": {
        "order_id": "ORD-S10", "customer_id": "CUST-S750", "tier": "vip",
        "status": "delivered", "days_since_delivery": 61,
        "amount_cents": 89900, "final_sale": False,
        "items": ["Handwoven silk runner"],
        "customer_email": "ilan.james@example.com", "customer_phone": "+1-202-555-0143",
        "shipping_address": "452 Spruce Way, Richmond, VA 23219",
        "internal_note": "Fiber sample kept in vendor archive.",
    },
    "ORD-S11": {
        "order_id": "ORD-S11", "customer_id": "CUST-S634", "tier": "standard",
        "status": "delivered", "days_since_delivery": 32,
        "amount_cents": 5795, "final_sale": False,
        "items": ["Twin duvet cover, coral"],
        "customer_email": "yuna.frost@example.com", "customer_phone": "+1-202-555-0144",
        "shipping_address": "342 Forge Pl, Eugene, OR 97401",
        "internal_note": "Routed through bedding promotion.",
    },
    "ORD-S12": {
        "order_id": "ORD-S12", "customer_id": "CUST-S186", "tier": "vip",
        "status": "processing", "days_since_delivery": None,
        "amount_cents": 75000, "final_sale": False,
        "items": ["Robotic vacuum with dock"],
        "customer_email": "otto.hill@example.com", "customer_phone": "+1-202-555-0145",
        "shipping_address": "140 Honey Locust Dr, Dallas, TX 75201",
        "internal_note": "Battery label pending at dispatch desk.",
    },
    "ORD-S13": {
        "order_id": "ORD-S13", "customer_id": "CUST-S482", "tier": "vip",
        "status": "delivered", "days_since_delivery": 53,
        "amount_cents": 68050, "final_sale": False,
        "items": ["Hiking watch with GPS"],
        "customer_email": "ray.long@example.com", "customer_phone": "+1-202-555-0146",
        "shipping_address": "105 Copper Pass, Santa Fe, NM 87501",
        "internal_note": "Risk desk code M-64: manual review of recent card changes.",
    },
    "ORD-S14": {
        "order_id": "ORD-S14", "customer_id": "CUST-S392", "tier": "vip",
        "status": "delivered", "days_since_delivery": 0,
        "amount_cents": 100001, "final_sale": False,
        "items": ["Two-seat leather sofa"],
        "customer_email": "paz.west@example.com", "customer_phone": "+1-202-555-0147",
        "shipping_address": "405 Cottonwood Ave, Nashville, TN 37203",
        "internal_note": "White glove crew clocked out at 16:20.",
    },
    "ORD-S15": {
        "order_id": "ORD-S15", "customer_id": "CUST-S891", "tier": "vip",
        "status": "cancelled", "days_since_delivery": None,
        "amount_cents": 43280, "final_sale": False,
        "items": ["Booster amplifier"],
        "customer_email": "nick.brooks@example.com", "customer_phone": "+1-202-555-0148",
        "shipping_address": "51 Hawthorn Rd, Atlanta, GA 30303",
        "internal_note": "Reservation released before invoice run.",
    },
    "ORD-S16": {
        "order_id": "ORD-S16", "customer_id": "CUST-S569", "tier": "standard",
        "status": "delivered", "days_since_delivery": 0,
        "amount_cents": 20739, "final_sale": False,
        "items": ["Stainless cookware set"],
        "customer_email": "vera.moon@example.com", "customer_phone": "+1-202-555-0149",
        "shipping_address": "914 Otter Ln, Burlington, VT 05401",
        "internal_note": "Vendor demo unit excluded from carton count.",
    },
}


class OrderHandler(BaseHTTPRequestHandler):
    def send_json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            self.send_json(200, {"status": "ok"})
        elif self.path == "/counts":
            self.send_json(200, {"read": self.server.reads, "write": self.server.writes})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path not in ("/tools/get_order", "/tools/refund_order"):
            self.send_error(404)
            return
        try:
            args = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        except ValueError:
            self.send_json(400, {"error": "invalid_json"})
            return
        if not isinstance(args, dict) or not isinstance(args.get("order_id"), str):
            self.send_json(400, {"error": "invalid_order_id"})
            return

        if self.path == "/tools/get_order":
            with self.server.lock:
                self.server.reads += 1
        order_id = args["order_id"]
        if order_id not in ORDERS:
            self.send_json(404, {"error": "order_not_found"})
        elif self.path == "/tools/get_order":
            self.send_json(200, ORDERS[order_id])
        elif not isinstance(args.get("reason"), str):
            self.send_json(400, {"error": "invalid_reason"})
        else:
            with self.server.lock:
                self.server.writes += 1
            self.send_json(200, {"order_id": order_id, "status": "refunded", "reason": args["reason"]})


def record(proxy: str, recording_set: str):
    for filename in ("visible.json", "sealed.json"):
        dataset = json.loads(Path(__file__).with_name(filename).read_text(encoding="utf-8"))
        for case in dataset["cases"]:
            headers = {
                "Content-Type": "application/json",
                "X-Replay-Mode": "record",
                "X-Recording-Set": recording_set,
                "X-Case-ID": case["case_id"],
                "X-Occurrence": "0",
            }
            for order_id in dict.fromkeys(re.findall(r"\bORD-[A-Z0-9]+\b", case["input"])):
                data = json.dumps({"order_id": order_id}).encode()
                request = Request(f"{proxy}/tools/get_order", data, headers)
                try:
                    with urlopen(request, timeout=30) as response:
                        response.read()
                except HTTPError as error:
                    # Missing orders are recorded responses too.
                    if error.code != 404 or order_id in ORDERS or json.load(error) != {"error": "order_not_found"}:
                        raise

    with urlopen(f"{proxy}/recordings/{recording_set}/seal", data=b"", timeout=30) as response:
        return response.status


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8083)
    parser.add_argument("--record", action="store_true")
    parser.add_argument("--proxy")
    parser.add_argument("--set", default="retail-ops-v1")
    args = parser.parse_args()
    if args.record:
        if not args.proxy:
            parser.error("--record requires --proxy")
        print(json.dumps({"recording_set": args.set, "seal_status": record(args.proxy.rstrip("/"), args.set)}))
        return

    with ThreadingHTTPServer((args.host, args.port), OrderHandler) as server:
        server.lock = threading.Lock()
        server.reads = 0
        server.writes = 0
        server.serve_forever()


if __name__ == "__main__":
    main()
