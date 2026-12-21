import os, pymongo, datetime

mongo_host = os.getenv('CDC_MONGO_HOST', 'mongodb.prod.svc.cluster.local')
mongo_pass = os.getenv('CDC_MONGO_PASSWORD', '')
client = pymongo.MongoClient(
    host=mongo_host, port=27017, username='root', password=mongo_pass, authSource='admin'
)
db = client['cache_testing']

n = str(datetime.datetime.utcnow())
# Only update first 200 docs by _id
docs = list(db['products'].find({}, {'_id': 1}).limit(200))
ids = [d['_id'] for d in docs]
update_op = {'$set': {'last_cdc_check': n, 'cdc_test_flag': True}}
result = db['products'].update_many({'_id': {'$in': ids}}, update_op)
print('Updated: ' + str(result.modified_count) + ' products — CDC events generated')
client.close()
