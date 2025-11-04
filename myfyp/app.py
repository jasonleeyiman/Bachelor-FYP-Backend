from bson import ObjectId
from pymongo import MongoClient
from flask import Flask, request, jsonify, redirect
from flask_restful import Api, Resource
from flask_cors import CORS
from random import randint
import atexit
import requests
import finnhub
import datetime
import numpy as np
from datetime import timedelta
import yfinance as yf
import pandas as pd
import math
import re
import time
import schedule
import secrets
import jwt
import json
import smtplib
import urllib.parse
import pytz
from pytz import timezone
from azure.communication.email import EmailClient
from google.oauth2 import id_token
from google.auth.transport.requests import Request
from yahoo_fin import stock_info as si
from apscheduler.schedulers.background import BackgroundScheduler
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO
from flask_socketio import send, emit
app = Flask(__name__)
CORS(app)
app.config['SECRET_KEY'] = 'secret!'
socketio = SocketIO(app, cors_allowed_origins="*")

api=Api(app)
# Connect to MongoDB
client = MongoClient('mongodb+srv://Jason:Lyw20020529%40@cluster0.u4gdefi.mongodb.net/')
db = client['FYPdata']
beginnerDB=db['beginner']
peDB=db['publicEnthusiastic']
following=db['following']
newsDB=db['stocknews']
admin=db['admin']
stockDB=client['stocks']
stockInfo=client['stockInformation']
lasthour=stockInfo['lasthour']
thishour=stockInfo['thishour']
homepagelasthour=stockInfo['homepageLastHour']
homepagethishour=stockInfo['homepageThisHour']
feedbackDB=client['Feedback']
feedback=feedbackDB['feedback']
# 關於forum聊天記錄的數據
forum=client['Forum']
topic=forum['Topic']
chat=forum['Chat']
like=forum['like']
reply=forum['Reply']
popular=stockDB['popular']
plazaLasthour=stockDB['plazaLasthour']
plazaThishour=stockDB['plazaThishour']
reportDB=client['Report']
report=reportDB['report']
# @socketio.on('connect')
# def handle_connect():
#     print('Client connected')

# @socketio.on('disconnect')
# def handle_disconnect():
#     print('Client disconnected')
# 定義定時任務，以每小時爲單位
def updateStockData():
    print('start')
    documents=list(thishour.find())
    if documents:
        # 刪除lasthour數據庫中數據
        lasthour.delete_many({})
        # 將thishour數據庫中數據轉移到lasthour
        stocks=thishour.find()
        for item in stocks:
            lasthour.insert_one(item)
        # 清空thishour
        thishour.delete_many({})
    # 在thishour數據庫中存儲下一小時數據
    fc=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
    popularStocks=si.get_day_most_active()[:100]
    stockSymbol=popularStocks['Symbol'].tolist()
    print(stockSymbol)
    for item in stockSymbol:
        stock=fc.company_profile2(symbol=item)
        quote=fc.quote(item)
        ticker=yf.Ticker(item)
        image=stock['logo']
        companyName=stock['name']
        marketCap=stock['marketCapitalization']
        if 'volume' in ticker.info:
            volume=ticker.info['volume']
        else:
            volume = '--'
        sector=stock['finnhubIndustry']
        weburl=stock['weburl']
        price=quote['pc']
        change=quote['dp']
        entity={
            'img': image,
            'symbol':item,
            'cn': companyName,
            'mc': marketCap,
            'volume': volume,
            'sector': sector,
            'weburl':weburl,
            'price': price,
            'change':change
        }
        thishour.insert_one(entity)
        time.sleep(1)
# 啓動定時任務
scheduler = BackgroundScheduler()
scheduler.add_job(updateStockData, 'cron', minute='59')
def updateHomePageData():
    documents=list(homepagethishour.find())
    if documents:
        homepagelasthour.delete_many({})
        stocks=homepagethishour.find()
        for item in stocks:
            homepagelasthour.insert_one(item)
        homepagethishour.delete_many({})
    fc=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
    popularStocks=si.get_day_most_active()[:5]
    stockSymbol=popularStocks['Symbol'].tolist()
    for item in stockSymbol:
        stock=fc.company_profile2(symbol=item)
        quote=fc.quote(item)
        image=stock['logo']
        companyName=stock['name']
        price=quote['pc']
        change=quote['d']
        percentageChange=quote['dp']
        entity={
            'img': image,
            'symbol':item,
            'name': companyName,
            'c': price,
            'dp':percentageChange,
            'd':change
        }
        homepagethishour.insert_one(entity)
        time.sleep(1)
scheduler.add_job(updateHomePageData, 'cron', minute='05')
# 設置一個任務，該任務是用於采集新聞數據並將其放入MongoDB中，且MongoDB數據每日更新一次
def storingnews():
    print('storing')
    finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
    news=finnhubClient.general_news('general', min_id=0)
    now=datetime.datetime.now()
    print('now:',now)
    weekAgo = now - datetime.timedelta(days=7)
    print('weekAgo:',weekAgo)
    nowUtc = datetime.datetime.strptime(str(now), '%Y-%m-%d %H:%M:%S.%f').strftime('%Y-%m-%d')
    print('nowUtc:',nowUtc)
    weekAgoUtc = datetime.datetime.strptime(str(weekAgo), '%Y-%m-%d %H:%M:%S.%f').strftime('%Y-%m-%d')
    print('weekAgoUtc:',weekAgoUtc)
    for new in news:
        dateTime=new['datetime']
        dt=datetime.datetime.fromtimestamp(dateTime).strftime('%Y-%m-%d')
        if datetime.datetime.strptime(str(weekAgoUtc),'%Y-%m-%d') <= datetime.datetime.strptime(str(dt),'%Y-%m-%d') <= datetime.datetime.strptime(str(nowUtc),'%Y-%m-%d'):
            new['datetime']=dt
            query={'id': new['id']}
            if newsDB.count_documents(query)==0:
                newsDB.insert_one(new)
    stockNewsDB=newsDB.find()
    for item in stockNewsDB:
        if datetime.datetime.strptime(str(item['datetime']),'%Y-%m-%d')<datetime.datetime.strptime(str(weekAgoUtc),'%Y-%m-%d'):
            newsDB.delete_one(item)
scheduler.add_job(storingnews, 'cron', hour=17, minute=30)
def plaza():
    documents=list(plazaThishour.find())
    if documents:
        # 刪除lasthour數據庫中數據
        plazaLasthour.delete_many({})
        # 將thishour數據庫中數據轉移到lasthour
        stocks=plazaThishour.find()
        for item in stocks:
            plazaLasthour.insert_one(item)
        # 清空thishour
        plazaThishour.delete_many({})
    fc=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
    popularStocks=si.get_day_most_active()[:5]
    stockSymbol=popularStocks['Symbol'].tolist()
    for item in stockSymbol:
        stock=fc.company_profile2(symbol=item)
        volume=yf.Ticker(item).info['volume']
        price=fc.quote(item)['pc']
        ent={
            'name':stock['name'],
            'symbol':stock['ticker'],
            'image':stock['logo'],
            'volume':volume,
            'price':price
        }
        plazaThishour.insert_one(ent)
        time.sleep(1)
scheduler.add_job(plaza, 'cron', minute='40')
def removeFeedback():
    feedback.delete_many({})
scheduler.add_job(removeFeedback, 'cron', year='*', month='12', day='31', hour='23', minute='59', second='0')
def resetBan():
    currentTime=datetime.datetime.now()
    ents=peDB.find({'ban': True, 'view': {'$exists': True}})
    for item in ents:
        if currentTime-item['ban_date']>timedelta(days=30):
            peDB.update_one({'_id': ObjectId(item['_id'])}, {'$set': {'ban': False}, '$unset': {'view': ""}})
# 用於處理通過GitHub登陸的用戶，對象是beginner
@app.route('/beginnerlogin/beginner',methods=['GET'])
def callback():
    # 获取重定向请求中的认证信息，如授权码
    code = request.args.get('code')
    print(code)
    # 從code中獲取token的步驟
    token_url='https://github.com/login/oauth/access_token'
    client_id='308fa7649d2e7d49a164'
    client_secret='aa66ff21ca52993403233bbb90f0f2c567cd61ec'
    # redirect_url='http://localhost:5000/beginnerlogin/beginner'
    response=requests.post(token_url, data={
        'client_id': client_id,
        'client_secret': client_secret,
        'code': code,
        # 'redirect_uri': redirect_url,
        # 'grant_type': 'urn:ietf:params:oauth:grant-type:device_code'
    },headers={
        'Accept':'application/json'
    })
    # 對token進行處理以獲取到相應用戶信息
    if response.status_code==200:
        data=response.json()
        token = data.get('access_token')
        print(token)
        url='https://api.github.com/user'
        headers={'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version':'2022-11-28'}
        res=requests.get(url,headers=headers)
        if res.status_code==200:
            user_data=res.json()
            print(user_data)
            print(f"Name: {user_data['login']}")
            user={'name': str(user_data['login']), 'platform': 'GitHub'}
            result=beginnerDB.find_one(user)
            if result is None:
                beginnerDB.insert_one(user)
            loginUser=beginnerDB.find_one({'name':str(user_data['login']),'platform': 'GitHub'})
            userToken=jwt.encode(
                {"user_id": str(loginUser["_id"]),'given_name':user_data['login'],'email':user_data['email'],'platform':'github','exp':datetime.datetime.now()+datetime.timedelta(hours=1)},
                app.config["SECRET_KEY"],
                algorithm="HS256"
            )
            return redirect(f'http://localhost:5173/beginnerlogin/beginner?type=github&token={userToken}')
        else:
            print(res)
            return 'Response not found'
    else:
        return 'Error occurred'
# 用於做token驗證的API，對象為beginner，平臺為github
@app.route('/api/beginnerlogin/github/check',methods=['POST'])
def beginnerGithubCheck():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
        print(token)
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        print(data)
        isValid=beginnerDB.find_one({'_id': ObjectId(data['user_id'])})
        print(isValid)
        if not isValid:
            return jsonify({'result': False})
        return jsonify({'result':True})
    except Exception as e:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
# 用於處理從Google登錄的用戶，對象是beginner
@app.route('/api/beginnerlogin/google',methods=['GET'])   
def Googlecallback():
    code = request.args.get('code')
    print(code)
    # 從code中獲取到相應token
    token_url='https://oauth2.googleapis.com/token'
    client_id='903436010910-q544fkssjqh6vvepjuho8qllq1tpagnk.apps.googleusercontent.com'
    client_secret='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'
    redirect_uri='http://localhost:5000/api/beginnerlogin/google'
    response=requests.post(token_url, data={
        'client_id': client_id,
        'client_secret': client_secret,
        'code': code,
        "redirect_uri": redirect_uri,
        'grant_type': 'authorization_code'
        # 'redirect_uri': redirect_url,
        # 'grant_type': 'urn:ietf:params:oauth:grant-type:device_code'
    },headers={
        'Accept':'application/json'
    })
    if response.status_code==200:
        data=response.json()
        token = data.get('access_token')
        url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
        res=requests.get(url)
        if res.status_code==200:
            userData=res.json()
            print(userData)
            # 解碼成功，緊接著就將用戶的一些信息放入MongoDB
            print(f"Email: {userData['email']}")
            user={'name': str(userData['email']), 'platform': 'Google'}
            result=beginnerDB.find_one(user)
            if result is None:
                beginnerDB.insert_one(user)
            loginUser=beginnerDB.find_one({'name':str(userData['email']),'platform': 'Google'})
            userToken = jwt.encode(
                {"user_id": str(loginUser["_id"]),'given_name':userData['given_name'],'email':userData['email'],'platform':'google','exp':datetime.datetime.now()+datetime.timedelta(hours=1)},
                app.config["SECRET_KEY"],
                algorithm="HS256"
            )
            print(datetime.datetime.now()+datetime.timedelta(hours=1))
            return redirect(f'http://localhost:5173/beginnerlogin/beginner?type=google&token={userToken}')
        else:
            print(res)
            return 'Response not found'
    else:
        # print(response.headers)
        return 'error ocurred'
# 用於做token驗證的API，對象為beginner，platform為google
@app.route('/api/beginnerlogin/google/check',methods=['POST'])
def beginnerGoogleCheck():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
        print(token)
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        print(data)
        isValid=beginnerDB.find_one({'_id': ObjectId(data['user_id'])})
        print(isValid)
        if not isValid:
            return jsonify({'result': False})
        return jsonify({'result':True})
    except Exception as e:
            return {
                "message": "Something went wrong",
                "data": None,
                "error": str(e)
            }, 500
# 用於處理來源於GitHub的登陸，對象是public enthusiastic
@app.route('/api/publicenthusiastic/login/github', methods=['GET'])
def GithubCallback():
    code = request.args.get('code')
    print(code)
     # 從code中獲取token的步驟
    token_url='https://github.com/login/oauth/access_token'
    client_id='3c66a2766245e07530fa'
    client_secret='28cac606aa643ea1ae62c854f9e45ecd2f05bb7d'
    response=requests.post(token_url, data={
        'client_id': client_id,
        'client_secret': client_secret,
        'code': code,
    },headers={
        'Accept':'application/json'
    })
    # 對token進行處理以獲取到相應用戶信息
    if response.status_code==200:
        data=response.json()
        token = data.get('access_token')
        print(token)
        url='https://api.github.com/user'
        headers={'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version':'2022-11-28'}
        res=requests.get(url,headers=headers)
        if res.status_code==200:
            user_data=res.json()
            print(f"Name: {user_data['login']}")
            user={'name': str(user_data['login']), 'platform': 'github', 'follow': [], 'logout':datetime.datetime.now(), 'login':datetime.datetime.now(), 'ban':False}
            result=peDB.find_one({'name': user['name'],'platform':'github'})
            if result is None:
                peDB.insert_one(user)
            else:
                peDB.find_one_and_update(
                    {
                        'name': user['name'],'platform':'github'
                    },
                    {
                        '$set':{'login':datetime.datetime.now()}
                    }
                )
            loginPE=peDB.find_one({'name':str(user_data['login']),'platform': 'github'})
            newToken=jwt.encode(
                {"user_id": str(loginPE["_id"]),'given_name':user_data['login'],'platform':'github','exp':datetime.datetime.now()+datetime.timedelta(hours=1)},
                app.config["SECRET_KEY"],
                algorithm="HS256"
            )
            return redirect(f'http://localhost:5173/publicenthusiasticlogin/publicenthusiastic?type=github&token={newToken}')
        else:
            print(res)
            return 'Response not found'
    else:
        return 'Error occurred'
# 用於對token的有效性進行檢查，對象為public enthusiasts，platform為github和google
@app.route('/api/pe/checktoken',methods=['POST'])
def peCheckToken():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
        print(token)
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        print(data)
        isValid=peDB.find_one({'_id': ObjectId(data['user_id'])})
        print(isValid)
        if not isValid:
            return jsonify({'result': False})
        return jsonify({'result':True})
    except Exception as e:
            return {
                "message": "Something went wrong",
                "data": None,
                "error": str(e)
            }, 500
# 用於處理admin的登陸
@app.route('/api/adminlogin',methods=['GET'])
def adminLogin():
    code = request.args.get('code')
    token_url='https://oauth2.googleapis.com/token'
    client_id='150190493933-6ld8tvf42c63dhcm5ud6e9mqec7f65ke.apps.googleusercontent.com'
    client_secret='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'
    redirect_uri='http://localhost:5000/api/adminlogin'
    response=requests.post(token_url, data={
        'client_id': client_id,
        'client_secret': client_secret,
        'code': code,
        "redirect_uri": redirect_uri,
        'grant_type': 'authorization_code'
    },headers={
        'Accept':'application/json'
    })
    print(response.status_code)
    if response.status_code==200:
        data=response.json()
        token = data.get('access_token')
        url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
        res=requests.get(url)
        if res.status_code==200:
            userData=res.json()
            print(userData)
            # 解碼成功，緊接著就將用戶的一些信息放入MongoDB
            print(f"Email: {userData['email']}")
            user={'email': str(userData['email']), 'platform': 'google'}
            result=admin.find_one(user)
            if result is None:
                return redirect(f'http://localhost:5173/adminlogin')
            else:
                return redirect(f'http://localhost:5173/adminlogin/adminbeginner?type=google&token={token}')
        else:
            print(res)
            return 'Response not found'
    else:
        # print(response.headers)
        return 'error ocurred'
# 檢查前端token value是否有效
@app.route('/api/check/admin',methods=['POST'])
def checkAdmin():
    platform=request.json.get('platform')
    token=request.json.get('token')
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'check': False})
    else:
        return jsonify({'check': True})
# 用於處理logout
@app.route('/api/logout',methods=['POST'])
def logout():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        peDB.find_one_and_update(
            {
                '_id':ObjectId(data['user_id']),
            },
            {
                '$set':{'logout': datetime.datetime.now()}
            }
        )
        return jsonify({'message':'Logout successfully'})
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 用於處理來源於Google的登陸，對象是public enthusiastic
@app.route('/api/publicenthusiastic/login/google',methods=['GET'])   
def GooglePELogin():
    code = request.args.get('code')
    print(code)
    # 從code中獲取到相應token
    token_url='https://oauth2.googleapis.com/token'
    client_id='832023087962-o0uaniqlk8u82rfvj6ng94jbuaa9gghp.apps.googleusercontent.com'
    client_secret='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'
    redirect_uri='http://localhost:5000/api/publicenthusiastic/login/google'
    response=requests.post(token_url, data={
        'client_id': client_id,
        'client_secret': client_secret,
        'code': code,
        "redirect_uri": redirect_uri,
        'grant_type': 'authorization_code'
        # 'redirect_uri': redirect_url,
        # 'grant_type': 'urn:ietf:params:oauth:grant-type:device_code'
    },headers={
        'Accept':'application/json'
    })
    if response.status_code==200:
        data=response.json()
        token = data.get('access_token')
        url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
        res=requests.get(url)
        if res.status_code==200:
            userData=res.json()
            print(userData)
            # 解碼成功，緊接著就將用戶的一些信息放入MongoDB
            print(f"Email: {userData['email']}")
            user={'name': str(userData['email']), 'platform': 'google', 'follow': [], 'logout':datetime.datetime.now(), 'login':datetime.datetime.now(), 'ban': False}
            result=peDB.find_one({'name': user['name'],'platform':'google'})
            if result is None:
                peDB.insert_one(user)
            else:
                peDB.find_one_and_update(
                    {'name': user['name'],'platform':'google'},
                    {
                        '$set':{
                            'login':datetime.datetime.now()
                        }
                    }
                )
            loginPE=peDB.find_one({'name':str(userData['email']),'platform': 'google'})
            newToken=jwt.encode(
                {"user_id": str(loginPE["_id"]),'given_name':userData['given_name'],'platform':'google','exp':datetime.datetime.now()+datetime.timedelta(hours=1),'email':str(userData['email'])},
                app.config["SECRET_KEY"],
                algorithm="HS256"
            )
            return redirect(f'http://localhost:5173/publicenthusiasticlogin/publicenthusiastic?type=google&token={newToken}')
        else:
            print(res)
            return 'Response not found'
    else:
        # print(response.headers)
        return 'error ocurred'
# 接下來的是beginner部分的homepage，在homepage上面應當顯示股市概況，因此需要一些數據，所以後端將會用來調取一些股市數據的API
# 對於製作o-table需要的所有數據，後端整合好了需要的數據並放在制定的API上面
@app.route('/api/popularstocks/information', methods=['GET'])
def homepageStockTable():
    try:
        # finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        # msft_quote = finnhubClient.quote('MSFT')
        # msft_img=finnhubClient.company_profile2(symbol='MSFT')['logo']
        # msft_quote.update({"name": "Microsoft", "symbol": "msft", "img": msft_img})
        # intc_quote = finnhubClient.quote('INTC')
        # intc_img=finnhubClient.company_profile2(symbol='INTC')['logo']
        # intc_quote.update({"name": "Intel", "symbol": "intc", "img": intc_img})
        # nflx_quote = finnhubClient.quote('NFLX')
        # nflx_img = finnhubClient.company_profile2(symbol='NFLX')['logo']
        # nflx_quote.update({"name": "Netflix", "symbol": "nflx", "img": nflx_img})
        # meta_quote = finnhubClient.quote('META')
        # meta_img=finnhubClient.company_profile2(symbol='META')['logo']
        # meta_quote.update({"name": "Meta", "symbol": "meta", "img": meta_img})
        # aapl_quote = finnhubClient.quote('AAPL')
        # aapl_img=finnhubClient.company_profile2(symbol='AAPL')['logo']
        # aapl_quote.update({"name": "Apple", "symbol": "aapl", "img": aapl_img})
        # hsi_quote = finnhubClient.quote('HSBC')
        # hsi_img=finnhubClient.company_profile2(symbol='HSBC')['logo']
        # hsi_quote.update({"name": "HSBC", "symbol": "HSBC", "img": hsi_img})
        # combined_quotes = [msft_quote, intc_quote, nflx_quote, meta_quote, aapl_quote, hsi_quote]
        homeList=homepagelasthour.find({})
        combined_quotes=[]
        for item in homeList:
            ent={
                '_id':str(item['_id']),
                'img':item['img'],
                'symbol':item['symbol'],
                'name':item['name'],
                'c':item['c'],
                'dp':item['dp'],
                'd':item['d'],
            }
            combined_quotes.append(ent)
        result={"stocks": combined_quotes}
        return jsonify(result)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 用於收集與新聞有關的數據，將最新的10個新聞導入到一個指定的API上
@app.route('/api/latestnews',methods=['GET'])
def fetchNews():
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        news=finnhubClient.general_news('general', min_id=0)
        for new in news:
            dateTime=new['datetime']
            new['datatime']=datetime.datetime.fromtimestamp(dateTime)
        # 根據時間進行排序
        sortedNews=sorted(news, key=lambda x: x['datetime'], reverse=True)
        result=sortedNews[:9]
        latestNews={"News": result}
        return jsonify(latestNews)
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
# 用於做graph頁面的數據處理
@app.route('/api/popularstocks/information/<symbol>',methods=['GET'])
def fetchStock(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        result=finnhubClient.company_profile2(symbol=symbol)['name']
        return jsonify({'Name': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 製造API接口將前端用於作圖的股票數據上傳上去
@app.route('/api/stock/pricedata/<symbol>', methods=['GET'])
def fetchPrice(symbol):
    try:
        data=yf.Ticker(symbol)
        hist=data.history(period='1mo')
        history=hist.reset_index().to_dict(orient='records')
        h={"history": history}
        return jsonify(h)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 製造API接口上傳新聞數據
@app.route('/api/company/news/<symbol>', methods=['GET'])
def fetchCompanyNews(symbol):
    try:
        finnhub_client = finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        endDate = datetime.datetime.today().strftime("%Y-%m-%d")  
        startDate = (datetime.datetime.today() - timedelta(days=2)).strftime("%Y-%m-%d")
        news = finnhub_client.company_news(symbol, _from=startDate, to=endDate)
        for item in news:
            dateTime=item['datetime']
            item['time']=datetime.datetime.fromtimestamp(dateTime)
        recentNews={"cn": news}
        return jsonify(recentNews)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
@app.route('/api/stock/pricedata/<symbol>/<period>', methods=['GET'])
def fetchprice(symbol,period):
    try:
        data=yf.Ticker(symbol)
        hist=data.history(period=period)
        print("Symbol "+symbol)
        print("Period "+period)
        history=hist.reset_index().to_dict(orient='records')
        h={"history": history}
        return jsonify(h)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 以下是推薦頁面部分的APIs
# 製造API，這個API是用於製作推薦頁面表格的，表格有很多欄，每一欄數據來源於不同的APIs，因此需要將不同的API信息整合到一個API上面
# 由於數據較多，加載時間可能會很長，因此有些數據必須放到mongodb
@app.route('/api/stocklist', methods=['GET'])
def stockList():
    try:
        stock_list=[]
        document=lasthour.find()
        for item in document:
            print(item)
            item['_id']=str(item['_id'])
            stock_list.append(item)
        # 特定股票的搜索功能，可以根據股票名搜索，也可以通過股票的symbol進行搜索 
        sort={}
        if 'sort_by' in request.args:
            sort_by = request.args.get('sort_by')
            sortBy=sort_by.split(".")
            print(sortBy[0])
            print(sortBy[1])
            if len(sortBy)>1:
                print('a')
                sort[sortBy[0]] = -1 if sortBy[1] == "desc" else 1
                print(sort)
        # 在後端做出相應的pagination
        page = int(request.args.get('page', 1))
        perPage=10
        skip=(page-1)*perPage
        # 對list實施sort，skip
        result=[]
        # partial matching功能
        s=[]
        total=0
        if 'stock' in request.args:
            print('stock')
            keyword=request.args.get('stock')
            for i in stock_list:
                if keyword.lower() in i['cn'].lower(): 
                    s.append(i)
            if 'sort_by' in request.args:
                sort_by = request.args.get('sort_by')
                sortBy=sort_by.split(".")
                temp=[]
                if 'sector' in request.args:
                    sector=request.args.get('sector')
                    for a in s:
                        if sector.lower() in a['sector'].lower():
                            temp.append(a)
                    result=sorted(temp, key=lambda x: x[sortBy[0]] * sort[sortBy[0]])[skip: skip+perPage]
                    total=len(temp)
                else:
                    result=sorted(s, key=lambda x: x[sortBy[0]] * sort[sortBy[0]])[skip: skip+perPage] 
                    total=len(s)  
            else:
                temp=[]
                if 'sector' in request.args:
                    sector=request.args.get('sector')
                    for b in s:
                        if sector.lower() in b['sector'].lower():
                            temp.append(b)
                    result=temp[skip: skip+perPage]
                    total=len(temp)    
                else:  
                    result=s[skip: skip+perPage]
                    total=len(s)
        else:
            if 'sort_by' in request.args:
                print('sort_by')
                sort_by = request.args.get('sort_by')
                sortBy=sort_by.split(".")
                temp=[]
                if 'sector' in request.args:
                    sector=request.args.get('sector')
                    for c in stock_list:
                        if sector.lower() in c['sector'].lower():
                            temp.append(c)
                    result=sorted(temp, key=lambda x: x[sortBy[0]] * sort[sortBy[0]])[skip: skip+perPage]
                    print(result)
                    total=len(temp)
                else:
                    result=sorted(stock_list, key=lambda x: x[sortBy[0]] * sort[sortBy[0]])[skip: skip+perPage]
                    total=len(stock_list)  
            else:
                temp=[]
                if 'sector' in request.args:
                    sector=request.args.get('sector')
                    print(sector.lower())
                    for d in stock_list:
                        print(d)
                        if sector.lower() in d['sector'].lower():
                            print(d['sector'].lower())
                            temp.append(d)
                    result=temp[skip: skip+perPage]
                    total=len(temp)
                else:
                    result=stock_list[skip: skip+perPage]
                    total=len(stock_list)
        # total=len(stockList)
        list={'list': result, 'total': total, 'page': page, 'perPage': perPage}
        return jsonify(list)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 統計我API上的股票信息產業種類，以及各個種類下公司的總數
@app.route('/api/stats/stock',methods=['GET'])
def estimateStock():
    try:
        stockList=[]
        stockSymbol=lasthour.find()
        for item in stockSymbol:
            symbol=item['symbol']
            sector=item['sector']
            entity={
                "Symbol": symbol,
                "Sector": sector
            }
            stockList.append(entity)
        sectorCount={}
        for item in stockList:
            sector=item['Sector']
            if sector in sectorCount:
                sectorCount[sector]+=1
            else:
                sectorCount[sector]=1
        print(sectorCount)
        result=[]
        for s, c in sectorCount.items():
            print(s)
            print(c)
            result.append({"Sector": s, "Count": c})
        print(result)
        return jsonify(result)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 接下來我會做一個frontend webpage，該page會有好幾幅圖，顯示該股票的歷史價格，銷量等信息
# 在顯示圖片信息之前，前端頁面要展示出相應的股票名稱及股票產業類型，接下來的API就要實現這個功能
@app.route('/api/stock/basicinformation/<symbol>', methods=['GET'])
def fetchInformation(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        image=finnhubClient.company_profile2(symbol=symbol)['logo']
        stock=yf.Ticker(symbol)
        Name=stock.info['shortName']
        Sector=stock.info['sector']
        return jsonify({'Name': Name, "Sector": Sector, "Image": image})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 一個API鏈接用於將最新的Open,Close,High,Low放在該股票對應的可視化頁面的首頁
@app.route('/api/quote/<symbol>', methods=['GET'])
def fetchQuote(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        result=finnhubClient.quote(symbol)
        return jsonify(result)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 一個API鏈接用於上載做recommending trends的bar chart數據
@app.route('/api/recommendation/trend/<symbol>',methods=['GET'])
def fetchTrend(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        trend=finnhubClient.recommendation_trends(symbol)
        result={'trend': trend}
        return jsonify(result)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 用於上載該公司Earning Surprise的數據
@app.route('/api/earning/surprise/<symbol>',methods=['GET'])
def earnSurprise(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        earningSurprise=finnhubClient.company_earnings(symbol, limit=5)
        result={'surprise': earningSurprise}
        return jsonify(result)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 用於上載公司的EPS數據
@app.route('/api/eps/<symbol>',methods=['GET'])
def findEPS(symbol):
    try:
        stock=yf.Ticker(symbol)
        # dataTemp=stock.quarterly_income_stmt.loc['Basic EPS']
        date=[col.strftime('%Y-%m-%d') if isinstance(col, pd.Timestamp) else col for col in stock.quarterly_income_stmt.columns]
        EPS=stock.quarterly_income_stmt.loc['Basic EPS'].tolist()
        filteredList=[x for x in EPS if not np.isnan(x)]
        average=np.mean(filteredList)
        updatedList = [average if np.isnan(x) else x for x in EPS]
        EPS=updatedList
        resultTemp=[]
        for i in range(len(date)):
            entity=[]
            entity.append(date[i])
            entity.append(EPS[i])
            resultTemp.append(entity)
        result=[]
        for row in resultTemp:
            item={'date': row[0], 'EPS':row[1]}
            result.append(item)
        return jsonify({'EPS': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 用於上載介紹公司的基本信息
@app.route('/api/introduction/<symbol>',methods=['GET'])
def introduction(symbol):
    try:
        stock=yf.Ticker(symbol)
        result=stock.info['longBusinessSummary']
        return jsonify({'introduction': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 上載關於股價percentage change的信息
@app.route('/api/percentage/change/<symbol>',methods=['GET'])
def percentage(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        stock=finnhubClient.quote(symbol)
        return jsonify({'percentage': stock['dp']})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 上載該公司dividend yield信息以及高出同行的百分比
@app.route('/api/dividend/yield/<symbol>',methods=['GET'])
def dividend(symbol):
    try:
        stock=yf.Ticker(symbol)
        if 'dividendYield' in stock.info:
            dy=stock.info['dividendYield']
        else:
            dy='--'
        # 從mongoDB裏面找出該公司的sector是什麽
        entity=lasthour.find_one({'symbol':symbol.upper()})
        sector=entity.get('sector')
        print(sector)
        entityList=[]
        for item in lasthour.find({'sector':sector}):
            entityList.append(item['symbol'])
        dyList=[]
        for item in entityList:
            s=yf.Ticker(item)
            if 'dividendYield' in s.info:
                dyList.append(s.info['dividendYield'])
        average=np.mean(dyList)
        a=len(dyList)
        b=len(entityList)
        for i in range(a,b):
            dyList.append(average)
        j=0
        print(dyList)
        for item in dyList:
            if dy!='--':
                if dy>item:
                    j=j+1
        percentage=j/len(dyList)
        if dy!='--':
            result=round(percentage,2)
        else:
            result='--'
        return jsonify({'dividendYield':dy,'percentage': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 上載Beta信息
@app.route('/api/beta/<symbol>',methods=['GET'])
def beta(symbol):
    try:
        stock=yf.Ticker(symbol)
        result=0
        if 'beta' in stock.info:
            result=stock.info['beta']
        else:
            result='--'
        return jsonify({'beta':result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 對同行Beta情況進行比較
@app.route('/api/beta/peer/<symbol>', methods=['GET'])
def peerBeta(symbol):
    try:
        entity=lasthour.find_one({'symbol':symbol.upper()})
        sector=entity.get('sector')
        entityList=[]
        for item in lasthour.find({'sector':sector}):
            entityList.append(item['symbol'])
        a=0
        b=0
        c=0
        for item in entityList:
            stock=yf.Ticker(item)
            if 'beta' in stock.info:
                if stock.info['beta']<0:
                    a=a+1
                elif stock.info['beta']>=0 and stock.info['beta']<1:
                    b=b+1
                else:
                    c=c+1
        print(a,b,c)
        resultList=[
            {
                'range': 'Less than 0',
                'amount': a
            },
            {
                'range': 'Between 0 and 1',
                'amount': b
            },
            {
                'range': 'Larger than 1',
                'amount': c
            }
        ]
        return jsonify({'beta': resultList})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 上載相似的公司信息
@app.route('/api/similar/<s>',methods=['GET'])
def similar(s):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        peerList=finnhubClient.company_peers(s)
        print(peerList)
        peerList.remove(s.upper())
        print(peerList)
        List=[]
        for peer in peerList:
            stock=finnhubClient.company_profile2(symbol=peer)
            quote=finnhubClient.quote(peer)
            stocks=yf.Ticker(peer)
            image=stock['logo']
            companyName=stock['name']
            marketCap=stock['marketCapitalization']
            if 'volume' in stocks.info:
                volume=stocks.info['volume']
            else:
                volume='--'
            sector=stock['finnhubIndustry']
            weburl=stock['weburl']
            price=quote['pc']
            change=quote['dp']
            entity={
                'img': image,
                'symbol':peer,
                'cn': companyName,
                'mc': marketCap,
                'volume': volume,
                'sector': sector,
                'weburl':weburl,
                'price': price,
                'change':change
            }
            List.append(entity)
        page = int(request.args.get('page', 1))
        perPage=3
        skip=(page-1)*perPage
        result=List[skip: skip+perPage]
        total=len(peerList)
        list={'list': result, 'total': total, 'page': page, 'perPage': perPage}
        return jsonify(list)
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 上載public enthusiastic頁面的最熱門的股票信息
@app.route('/api/pe/popular/stock', methods=['GET'])
def peps():
    try:
        popularStocks=si.get_day_most_active()[:6]
        stockList=popularStocks['Symbol'].tolist()
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        stock=[]
        for item in stockList:
            quote = finnhubClient.quote(item)
            name=finnhubClient.company_profile2(symbol=item)['name']
            img=finnhubClient.company_profile2(symbol=item)['logo']
            quote.update({"name": name, "symbol": item, "img": img})
            stock.append(quote)
        return jsonify({"stocks": stock})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 用於public enthusiastic通過symbol查找公司名
@app.route('/api/pe/stockName/<symbol>',methods=['GET'])
def stockName(symbol):
    try:
        finnhubClient=finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        result=finnhubClient.company_profile2(symbol=symbol)['name']
        return jsonify({'name': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
@app.route('/api/add/topic',methods=['POST'])
def addTopic():
    try:
        Topic=request.json.get('topic')
        check=Topic.lower()
        print(Topic)
        print(check)
        # 檢查這個topic是否在MongoDB裏面有存在
        isExist=topic.find_one({'topicLower': check})
        entity={
            'topic': Topic,
            'topicLower': check,
            'chat': [],
            'createdAt': datetime.datetime.now(),
            'modifiedAt': datetime.datetime.now(),
            'view':[]
        }
        # 將這個entity插入到MongoDB裏面
        if isExist:
            return jsonify({'message': 'Discussion thread created unsuccessfully'}),500
        else:
            topic.insert_one(entity)
            return jsonify({'message': 'Discussion thread created successfully'}),201 
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 看該topic消息功能
@app.route('/api/see/topic',methods=['POST'])
def seeTopic():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        print(userInfo)
        platform=userInfo['platform']
        t=request.json.get('topic')
        print(t)
        topicLower=t.lower()
        if platform=='github':
            name=userInfo['given_name']
        elif platform=='google':
            email=peDB.find_one({'_id':ObjectId(userInfo['user_id'])})['name']
            name=userInfo['given_name']
        ent={}
        if platform=='github':
            ent={
                'name':name,
                'platform':'github',
                'time':datetime.datetime.now()
            }
        if platform=='google':
            ent={
                'name':name,
                'email':email,
                'platform':'google',
                'time':datetime.datetime.now()
            }
        tgtTopic=topic.find_one({'topicLower':topicLower})
        isExist=False
        tgtObjectIndex=0
        if platform=='github' and len(tgtTopic['view'])>0:
            for index, item in enumerate(tgtTopic['view']):
                if item['platform']=='github' and item['name']==name:
                    isExist=True
                    tgtObjectIndex=index
        if platform=='google' and len(tgtTopic['view'])>0:
            for index, item in enumerate(tgtTopic['view']):
                if item['platform']=='google' and item['email']==email:
                    isExist=True
                    tgtObjectIndex=index
        if isExist==False:
            topic.find_one_and_update(
                {
                    'topicLower':topicLower
                },
                {
                    '$push':{'view':ent}
                }
            )
        else:
            topic.find_one_and_update(
                {
                    'topicLower':topicLower
                },
                {
                    '$set':{f"view.{tgtObjectIndex}.time": datetime.datetime.now()}
                }
            )
        return jsonify({'read':True})
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 將topic裏面的内容擺放到合資格訪問人士的API上面
@app.route('/api/forum/topic',methods=['POST'])
def detoken():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
    platform=userInfo['platform']
    st=request.json.get('st')
    print(platform)
    print('st',st)
    name=''
    if platform=='github':
        name=userInfo['given_name']
    else:
        _id=userInfo['user_id']
        name=peDB.find_one({'_id':ObjectId(_id)})['name']
    print(name)
    pe=peDB.find()
    isExist=False
    for entity in pe:
        print(entity)
        if entity['name']==name:
            isExist=True
            break
    print(isExist)
    if not isExist:
        return jsonify({'message': 'Unauthorized'}),401
    documents=topic.find()
    topicList=[]
    for entity in documents:
        topicList.append(entity)
    # topicList = sorted(topicList, key=lambda e: datetime.datetime.strptime(e['modifiedAt'], '%Y/%m/%d'), reverse=True)
    topicList = sorted(topicList, key=lambda e: datetime.datetime.fromisoformat(str(e['modifiedAt']).replace("Z", "+00:00")), reverse=True)
    print('topicList: ',topicList)
    topicListTemp=[]
    for entity in topicList:
        modifyTime=entity['modifiedAt']
        modifyTime = str(modifyTime)
        date=datetime.datetime.fromisoformat(modifyTime.replace("Z", "+00:00"))
        modifiedAt=date.strftime("%Y/%m/%d")
        lastMsgId=entity['chat'][-1] if entity['chat'] else None
        chatEntity=chat.find_one({'_id': ObjectId(lastMsgId)})
        lastMessage=chatEntity['chat'] if entity['chat'] else None
        print(entity['topic'],':',chatEntity)
        # 檢查新消息已讀情況
        isRead=False
        if len(entity['chat'])==0:
            isRead=True
        exist=False
        if platform=='github' and len(entity['view'])>0:
            for item in entity['view']:
                if item['platform']=='github' and item['name']==name:
                    viewTime=datetime.datetime.fromisoformat(str(item['time']))
                    exist=True
        elif platform=='google' and len(entity['view'])>0:
            for item in entity['view']:
                if item['platform']=='google' and item['email']==name:
                    viewTime=datetime.datetime.fromisoformat(str(item['time']))
                    exist=True
        modified=datetime.datetime.fromisoformat(str(entity['modifiedAt']))
        if exist and viewTime>modified:
            isRead=True
        tgtName=''
        if len(entity['chat'])>0 and exist:
            tgtPlatform=chat.find_one({'_id':entity['chat'][-1]})['platform']
            tgt=chat.find_one({'_id':entity['chat'][-1]})
            if tgtPlatform=='github':
                tgtName=tgt['username']
            elif tgtPlatform=='google':
                tgtName=tgt['email']
            if viewTime<modified:
                if tgtPlatform==platform and tgtName==name:
                    isRead=True
        entityData={
            '_id': str(entity["_id"]),
            'topic': entity["topic"],
            'chat': [str(id) for id in entity["chat"]],
            'createdAt': entity["createdAt"],
            'modifiedAt': modifiedAt,
            'lastMessage': lastMessage,
            'read':isRead
        }
        if st!='':
            print('st !=  ')
            if st.lower() in entityData['topic'].lower():
                topicListTemp.append(entityData)
        else:
            topicListTemp.append(entityData)
    topicList=topicListTemp
    print(topicList)
    if 'query' in request.args:
        query=int(request.args.get('query'))
        print(query)
        topicList=topicList[:query]
    print(topicList)
    return jsonify({'topic': topicList}),200
# 將該用戶關注的股票返回給frontend
@app.route('/api/follow/list',methods=['POST'])
def follow():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
        print(token)
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        print('_id:')
        print('_id: ',data['user_id'])
        isExist=False
        tgtPE=peDB.find_one({'_id':ObjectId(data["user_id"])})
        if tgtPE:
            isExist=True
        if not isExist:
            return jsonify({'message': 'Unauthorized'}),401
        return jsonify({'follow':tgtPE['follow']})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 發送消息功能的後端API
@app.route('/api/message/sending',methods=['POST'])
def sendMessage():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=request.get_json()
        userInformation=data.get('userInformation')
        message=data.get('message')
        print('message: ',message)
        print('userInformation: ',userInformation)
        # 將消息内容放入mongoDB
        userInfo=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        platform=userInfo['platform']
        name=''
        email=''
        if platform=='github':
            name=userInfo['given_name']
        else:
            name=userInfo['given_name']
            _id=userInfo['user_id']
            email=peDB.find_one({'_id':ObjectId(_id)})['name']
        print("dllmName",name)
        if platform=='github':
            entity={
                'username': name,
                'chat':message['text'],
                'comment':[],
                'like': [],
                'time':datetime.datetime.now(),
                'platform':platform,
                'topic':message['topic']
            }
        else:
            entity={
                'username': name,
                'chat':message['text'],
                'comment':[],
                'like': [],
                'time':datetime.datetime.now(),
                'platform':platform,
                'email':email,
                'topic':message['topic']
            }
        print("ID",entity)
        if message['text']!='':
            chat.insert_one(entity)
            topic.find_one_and_update(
                {'topicLower': message['topic'].lower()},
                {
                    '$push': {'chat': entity['_id']},
                    '$set': {'modifiedAt': datetime.datetime.now()}
                }
            )
        # 只有具備token和platform才能夠訪問相應的API
        msgIDList=topic.find_one({'topicLower': message['topic'].lower()})['chat']
        print('msgIdList: ',msgIDList)
        result=[]
        for msgID in msgIDList:
            msg=chat.find_one({'_id':msgID})
            print('DLLM: ',msg)
            time=msg['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            sendAt=date.strftime("%Y/%m/%d")
            likeList=msg['like']
            isLike=False
            for like in likeList:
                if platform=='github' and name==like['username']:
                    isLike=True
                elif platform=='google':
                    if 'email' in like and email==like['email']:
                        isLike=True
            if msg['platform']=='github':        
                ent={
                    '_id': str(msg['_id']),
                    'username': msg['username'],
                    'chat': msg['chat'],
                    'comment': len(msg['comment']),
                    'like': len(msg['like']),
                    'time': sendAt,
                    'isLike': isLike,
                    'topic':msg['topic']
                }
            elif msg['platform']=='google':
                ent={
                    '_id': str(msg['_id']),
                    'username': msg['username'],
                    'chat': msg['chat'],
                    'comment': len(msg['comment']),
                    'like': len(msg['like']),
                    'time': sendAt,
                    'isLike': isLike,
                    'email':msg['email'],
                    'topic':msg['topic']
                }
            print("entDLLM: ",ent)
            result.append(ent)
        # 將API上面的消息記錄返回給前端
        print('resultDLLM: ',result, 'token: ',token)
        socketio.emit('response',result[-1])
        return jsonify({'result': result})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 負責給消息點贊的API
@app.route('/api/give/like',methods=['POST'])
def giveLike():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        data=request.get_json()
        messageId=data.get('message')
        platform=userInfo['platform']
        if platform=='google':
            email=peDB.find_one({'_id':ObjectId(userInfo['user_id'])})['name']
        name=userInfo['given_name']
        if platform=='github':
            entity={
                'username':name,
                'platform':platform,
                'view':False,
                'time':datetime.datetime.now()
            }
        elif platform=='google':
            entity={
                'username':name,
                'platform':platform,
                'email':email,
                'view':False,
                'time':datetime.datetime.now()
            }
        chat.find_one_and_update(
            {'_id': ObjectId(messageId)},
            {
                '$push':{'like':entity}
            }
        )
        updatedMsg=chat.find_one({'_id': ObjectId(messageId)})
        time=updatedMsg['like'][-1]['time']
        time=str(time)
        date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
        giveAt=date.strftime("%Y/%m/%d %H:%M")
        if platform=='github':
            ent={
                '_id': str(updatedMsg['_id']),
                'chat':updatedMsg['chat'],
                'like':len(updatedMsg['like']),
                'name':name,
                'time':giveAt,
                'platform':'github'
            }
        elif platform=='google':
            ent={
                '_id': str(updatedMsg['_id']),
                'chat':updatedMsg['chat'],
                'like':len(updatedMsg['like']),
                'name':name,
                'time':giveAt,
                'platform':'google',
                'email':email
            }
        print('messageID: ',messageId)
        print('emit: ',ent)
        socketio.emit('like',ent)
        # like.insert_one(ent)/api/give/like
        return jsonify({"message": "Give like successfully."})
    except Exception as e:
        return jsonify({"message": "Error", "error": str(e)})
# 負責收讚的API
@app.route('/api/receive/like',methods=['POST'])
def receiveLike():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        platform=data['platform']
        name=''
        if platform=='github':
            name=data['given_name']
        else:
            id=data['user_id']
            name=peDB.find_one({'_id':ObjectId(id)})['name']
        if platform=='github':
            messageList=chat.find({'platform':platform,'username':name})
            for i in messageList:
                for j in i['like']:
                    if j['view']==False:
                        j['view']=True
                chat.update_one({'_id': i['_id']}, {"$set": i})
        elif platform=='google':
            messageList=chat.find({'platform':platform,'email':name})
            for i in messageList:
                for j in i['like']:
                    if j['view']==False:
                        j['view']=True
                chat.update_one({'_id': i['_id']}, {"$set": i})
        return jsonify({'newmsg':False})
    except Exception as e:
        return jsonify({'newmsg':True})
@app.route('/api/msg',methods=['POST'])
def msg():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
    platform=userInfo['platform']
    name=''
    if platform=='github':
        name=userInfo['given_name']
    else:
        _id=userInfo['user_id']
        name=peDB.find_one({'_id':ObjectId(_id)})['name']
    result=[]
    if platform=='github':
        entityList=chat.find({'platform':'github','username':name})
        for i in entityList:
            time=i['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            sendAt=date.strftime("%Y/%m/%d")
            likeList=i['like']
            isLike=False
            for like in likeList:
                if platform==like['platform'] and name==like['username']:
                    isLike=True       
            ent={
                '_id': str(i['_id']),
                'username': i['username'],
                'chat': i['chat'],
                'comment': i['comment'],
                'like': len(i['like']),
                'time': sendAt,
                'isLike': isLike
            }
            result.append(ent)
    elif platform=='google':
        entityList=chat.find({'platform':'google','email':name})
        for i in entityList:
            time=i['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            sendAt=date.strftime("%Y/%m/%d")
            likeList=i['like']
            isLike=False
            for like in likeList:
                if platform==like['platform'] and name==like['username']:
                    isLike=True   
            ent={
                '_id': str(i['_id']),
                'username': i['username'],
                'chat': i['chat'],
                'comment': i['comment'],
                'like': len(i['like']),
                'time': sendAt,
                'isLike': isLike,
                'email':i['email']
            }
            result.append(ent)
    return jsonify({'result':result})
# 負責將點贊的消息傳給前端
@app.route('/api/like',methods=['POST'])
def like():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        platform=userInfo['platform']
        name=''
        if platform=='github':
            name=userInfo['given_name']
        else:
            _id=userInfo['user_id']
            name=peDB.find_one({'_id':ObjectId(_id)})['name']
        entityList=[]
        if platform=='github':
            entityList=chat.find({'platform':'github','username':name})
        elif platform=='google':
            entityListTemp=chat.find({'platform':'google'})
            for i in entityListTemp:
                if i['email']==name:
                    entityList.append(i)
        print('List: ',entityList)
        resultTemp=[]
        for item in entityList:
            if len(item['like'])!=0:
                id=str(item['_id'])
                c=item['chat']
                for i in item['like']:
                    ent={
                        '_id':id,
                        'chat':c,
                        'username':i['username'],
                        'platform':i['platform'],
                        'time':i['time'],
                        'view':i['view']
                    }
                    resultTemp.append(ent)
        resultTemp=sorted(resultTemp, key=lambda x: x['time'])
        result=[]
        for j in resultTemp:
            time=j['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            giveAt=date.strftime("%Y/%m/%d %H:%M")
            ent={
                '_id':j['_id'],
                'chat':j['chat'],
                'name':j['username'],
                'platform':j['platform'],
                'view':j['view'],
                'time':giveAt
            }
            result.append(ent)
        return jsonify({'result': result})
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 負責傳送direct message的API
@app.route('/api/send/direct/message',methods=['POST'])
def sendDM():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data=request.get_json()
        id=data.get('id')
        userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        platform=userInfo['platform']
        print(platform)
        name=''
        email=''
        if platform=='github':
            name=userInfo['given_name']
        elif platform=='google':
            name=userInfo['given_name']
            _id=userInfo['user_id']
            email=peDB.find_one({'_id':ObjectId(_id)})['name']
        if platform=='github':
            entity={
                'username':name,
                'platform':'github',
                'view':False,
                'time':datetime.datetime.now()
            }
        if platform=='google':
            entity={
                'username':name,
                'email':email,
                'platform':'google',
                'view':False,
                'time':datetime.datetime.now()
            }
        chat.find_one_and_update(
            {'_id': ObjectId(id)},
            {
                '$push':{'comment':entity}
            }
        )
        updatedMSG=chat.find_one({'_id':ObjectId(id)})
        time=updatedMSG['comment'][-1]['time']
        time=str(time)
        date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
        commentAt=date.strftime("%Y/%m/%d %H:%M")
        if platform=='github':
            ent={
                '_id':str(updatedMSG['_id']),
                'chat':updatedMSG['chat'],
                'comment':len(updatedMSG['comment']),
                'name':name,
                'time':commentAt,
                'platform':'github',
                'topic':updatedMSG['topic']
            }
        if platform=='google':
            ent={
                '_id':str(updatedMSG['_id']),
                'chat':updatedMSG['chat'],
                'comment':len(updatedMSG['comment']),
                'name':name,
                'time':commentAt,
                'platform':'google',
                'email':email,
                'topic':updatedMSG['topic']
            }
        socketio.emit('comment',ent)
        return jsonify({'a':'b'})
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 負責檢查有無未讀DM的API
@app.route('/api/accept/dm',methods=['POST'])
def checkDM():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
        platform=userInfo['platform']
        name=''
        if platform=='github':
            name=userInfo['given_name']
        else:
            id=userInfo['user_id']
            name=peDB.find_one({'_id':ObjectId(id)})['name']
        if platform=='github':
            dmList=chat.find({'platform':'github','username':name})
            for i in dmList:
                for j in i['comment']:
                    if j['view']==False:
                        j['view']=True
                chat.update_one({'_id': i['_id']}, {"$set": i})
        elif platform=='google':
            dmList=chat.find({'platform':'google','email':name})
            for i in dmList:
                for j in i['comment']:
                    if j['view']==False:
                        j['view']=True
                chat.update_one({'_id': i['_id']}, {"$set": i})
        return jsonify({'newDM':False})
    except Exception as e:
        return jsonify({'newDM':True})
# 將所有DM以時間順序傳給前端
@app.route('/api/dm',methods=['POST'])
def DM():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    userInfo=jwt.decode(token,app.config['SECRET_KEY'],algorithms=['HS256'])
    platform=userInfo['platform']
    name=''
    if platform=='github':
        name=userInfo['given_name']
    else:
        _id=userInfo['user_id']
        name=peDB.find_one({'_id':ObjectId(_id)})['name']
    entityList=[]
    if platform=='github':
        entityList=chat.find({'platform':'github','username':name})
    elif platform=='google':
        entityListTemp=chat.find({'platform':'google'})
        for i in entityListTemp:
            if i['email']==name:
                entityList.append(i)
    resultTemp=[]
    for item in entityList:
        if len(item['comment'])!=0:
            id=str(item['_id'])
            c=item['chat']
            t=item['topic']
            for i in item['comment']:
                ent={
                    '_id':id,
                    'chat':c,
                    'username':i['username'],
                    'platform':i['platform'],
                    'time':i['time'],
                    'view':i['view'],
                    'topic':t
                }
                resultTemp.append(ent)
    resultTemp=sorted(resultTemp, key=lambda x: x['time'])
    result=[]
    for j in resultTemp:
        time=j['time']
        time=str(time)
        date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
        giveAt=date.strftime("%Y/%m/%d %H:%M")
        ent={
            '_id':j['_id'],
            'chat':j['chat'],
            'name':j['username'],
            'platform':j['platform'],
            'view':j['view'],
            'topic':j['topic'],
            'time':giveAt
        }
        result.append(ent)
    return jsonify({'result': result})
# 將100個最流行的股票返回給前端
@app.route('/api/popular/nine',methods=['GET'])
def insertToDB():
    list=popular.find()
    result=[]
    for item in list:
        entity={
            'img':item['img'],
            'name':item['name'],
            'symbol':item['symbol'],
            'sector':item['sector']
        }
        result.append(entity)
    page = int(request.args.get('page', 1))
    perPage=6
    skip=(page-1)*perPage
    result=result[skip: skip+perPage]
    return jsonify({'result':result,"total":100,"perPage":perPage,"totalPage":round(100/perPage)})
# 將用戶選擇的股票插入MongoDB
@app.route('/api/focus/insert',methods=['POST'])
def insert():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data = jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        # # 成功detoken之後在數據庫裏尋找到相應的用戶entity
        req=request.get_json()
        pe=peDB.find_one({'_id':ObjectId(data['user_id'])})
        isExist=False
        if pe:
            isExist=True
        if not isExist:
            return jsonify({'message': 'Unauthorized'}),401
        symbol = req['symbol']
        # 找到之後則find_one_and_update
        peDB.find_one_and_update(
            {'_id': ObjectId(data['user_id'])},
            {
                '$push': {'follow': symbol},
            }
        )
        ent={
            'symbol':req['symbol'],
            'image':req['image'],
            'name':req['name'],
            'sector':req['sector'],
            'follower':ObjectId(data['user_id'])
        }
        following.insert_one(ent)
        return jsonify({'message':"Insert successful"}), 200
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 將用戶取消關注的股票從MongoDB裏面移除
@app.route('/api/focus/delete',methods=['POST'])
def unfollow():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data = jwt.decode(token, app.config['SECRET_KEY'], algorithms=['HS256'])
        req=request.get_json()
        pe=peDB.find({'_id':ObjectId(data['user_id'])})
        isExist=False
        if pe:
            isExist=True
        if not isExist:
            return jsonify({'message': 'Unauthorized'}),401
        symbol = req['symbol']
        peDB.find_one_and_update(
            {'_id': ObjectId(data['user_id'])},
            {
                '$pull': {'follow': symbol},
            }
        )
        following.find_one_and_delete({"symbol": symbol, "follower": ObjectId(data['user_id'])})
        stockList=peDB.find_one({'_id': ObjectId(data['user_id'])})
        return jsonify({'list':stockList['follow'],'message':"Delete successful"}), 200
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 對於股票新聞頁面，設立這一個API，并將該用戶關注股票的詳細信息發送給前端
@app.route('/api/follow/list/detail', methods=['POST'])
def followListDetail():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        data = jwt.decode(token, app.config['SECRET_KEY'], algorithms=['HS256'])
        pe=peDB.find_one({'_id':ObjectId(data['user_id'])})
        isExist=False
        if pe:
            isExist=True
        if not isExist:
            return jsonify({'message': 'Unauthorized'}),401
        followSymbolList=pe['follow']
        print(pe['follow'])
        page = int(request.args.get('page', 1))
        perPage=5
        skip=(page-1)*perPage
        followList=[]
        for symbol in followSymbolList:
            entity=following.find_one({"symbol": symbol, "follower": ObjectId(pe['_id'])})
            entity['_id']=str(entity['_id'])
            entity['follower']=str(entity['follower'])
            followList.append(entity)
        result=followList[skip: skip+perPage]
        return jsonify({'result': result, 'total':len(followList)})
    except Exception as e:
        return {
            "message": "Something went wrong",
            "data": None,
            "error": str(e)
        }, 500
# 用於搜集最近一周的所有新聞
@app.route('/api/lastweek/news',methods=['GET'])
def fetchLastweekNews():
    try:
        symbol=request.args.get('symbol','')
        print(symbol)
        filteredNews = []
        stockNewsDB=newsDB.find()
        for item in stockNewsDB:
            ent={
                '_id': str(item['_id']),
                'category': item['category'],
                'datetime': item['datetime'],
                'headline': item['headline'],
                'image': item['image'],
                'related': item['related'],
                'source': item['source'],
                'summary': item['summary'],
                'url': item['url']
            }
            filteredNews.append(ent)
        # 根據時間進行排序
        page = int(request.args.get('page', 1))
        perPage=5
        skip=(page-1)*perPage
        sortedNews=sorted(filteredNews, key=lambda x: x['datetime'], reverse=True)[skip: skip+perPage]
        latestNews={"News": sortedNews,"total": len(filteredNews), "totalPage": math.ceil(len(filteredNews)/perPage)}
        return latestNews
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
# 搜集最近一周單個股票的所有新聞
@app.route('/api/symbol/news/<symbol>',methods=['GET'])
def fetchSymbolNews(symbol):
    try:
        finnhubClient = finnhub.Client(api_key="ck4mhqhr01qus81q2920ck4mhqhr01qus81q292g")
        now=datetime.datetime.now()
        weekAgo = now - datetime.timedelta(days=7)
        nowUtc = datetime.datetime.strptime(str(now), '%Y-%m-%d %H:%M:%S.%f').strftime('%Y-%m-%d')
        weekAgoUtc = datetime.datetime.strptime(str(weekAgo), '%Y-%m-%d %H:%M:%S.%f').strftime('%Y-%m-%d')
        symbolNews=finnhubClient.company_news(symbol, _from=weekAgoUtc, to=nowUtc)
        filteredNews=[]
        for item in symbolNews:
            ent={
                'category': item['category'],
                'datetime': datetime.datetime.fromtimestamp(item['datetime']).strftime('%Y-%m-%d'),
                'headline': item['headline'],
                'image': item['image'],
                'related': item['related'],
                'source': item['source'],
                'summary': item['summary'],
                'url': item['url']
            }
            filteredNews.append(ent)
        # 根據時間進行排序
        page = int(request.args.get('page', 1))
        perPage=5
        skip=(page-1)*perPage
        sortedNews=sorted(filteredNews, key=lambda x: x['datetime'], reverse=True)[skip: skip+perPage]
        latestNews={"News": sortedNews,"total": len(filteredNews), "totalPage": math.ceil(len(filteredNews)/perPage)}
        return latestNews
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
# 對於public enthusiastics，將最熱門的股票擺上該API
@app.route('/api/plaza',methods=['GET'])
def stockPlaza():
    try:
        pl=plazaLasthour.find()
        plazaList=[]
        for item in pl:
            ent={
               '_id': str(item['_id']),
               'name': item['name'],
               'symbol': item['symbol'],
               'image': item['image'],
               'volume': item['volume'],
               'price': item['price']
            }
            plazaList.append(ent)
        return jsonify({'result': plazaList})
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
@app.route('/api/send/feedback',methods=['POST'])
def sendFeedback():
    print('404 dllm')
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        print('abcd')
        print(token)
        data = request.get_json()
        print(data)
        if data is None:
            return "No data provided", 400
        fb=data.get('feedback')
        print('fb: ',fb)
        name=''
        userInfo=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        isValid=beginnerDB.find_one({'_id': ObjectId(userInfo['user_id'])})
        if isValid:
            platform=userInfo['platform']
            if platform=='google':
                name=userInfo['email']
            elif platform=='github':
                name=userInfo['given_name']
            entity={
                'name': name,
                'platform': platform,
                'experience': fb['experience'],
                'quality': fb['quality'],
                'usefulness': fb['usefulness'],
                'understanding': fb['understanding'],
                'appearance': fb['appearance'],
                'suggestion': fb['suggestion'],
                'time':datetime.datetime.now(),
                'view':False
            }
            feedback.insert_one(entity)
            return jsonify({"message":"Remember the maxium for a user in 1 year to give feedback is 10, so check carefully before submitting."})
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
@app.route('/api/fetch/feedback',methods=['POST'])
def fetchFeedback():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    try:
        name=''
        userInfo=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
        isValid=beginnerDB.find_one({'_id': ObjectId(userInfo['user_id'])})
        if not isValid:
            return jsonify({'message': 'Unauthorized'}),401
        platform=userInfo['platform']
        if platform=='github':
            name=userInfo['given_name']
        elif platform=='google':
            name=userInfo['email']
        query={'name':name,'platform':platform}
        entity=feedback.count_documents(query)
        if entity:
            return jsonify({'result': entity,'filled':True})
        else:
            return jsonify({'result': 0, 'filled': False})
    except Exception as e:
        return jsonify({"message":"Error", "error": str(e)})
@app.route('/api/report',methods=['POST'])
def submitReport():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    data=request.get_json()
    msgInfo=data.get('messageInformation')
    r=data.get('report')
    userInfo=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
    platform=userInfo['platform']
    id=msgInfo['msgID']
    reportReason=r['reason']
    reportDetail=r['explaination']
    name=''
    if platform=='github':
        name=userInfo['given_name']
    elif platform=='google':
        name=peDB.find_one({'_id':ObjectId(userInfo['user_id'])})['name']
    reportedMsgEnt=chat.find_one({'_id': ObjectId(id)})
    reportedPersonPlatform=reportedMsgEnt['platform']
    reportedPersonName=''
    if reportedPersonPlatform=='github':
        reportedPersonName=reportedMsgEnt['username']
    elif reportedPersonPlatform=='google':
        reportedPersonName=reportedMsgEnt['email']
    reportedMsg=reportedMsgEnt['chat']
    ent={
        'reporterName':name,
        'reporterPlatform':platform,
        'reportedMsg':reportedMsg,
        'reportReason':reportReason,
        'reportDetail':reportDetail,
        'reportedPersonName':reportedPersonName,
        'reportedPersonPlatform':reportedPersonPlatform,
        'time':datetime.datetime.now(),
        'view':False
    }
    report.insert_one(ent)
    return jsonify({'message':'We have received your report, thank you for your efforts in creating a civilized chat environment'})
# 與admin有關的API，關於接收feedback的
@app.route('/api/retrieve/feedback',methods=['POST'])
def retrieveFeedback():
    data=request.get_json()
    if data is None:
        return "No data provided", 400
    token=data['token']
    platform=data['platform']
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'message': 'Unauthorized'}),401
    else:
        page = int(request.args.get('page', 1))
        perPage=10
        skip=(page-1)*perPage
        f=[]
        for item in feedback.find({'view':False}):
            time=item['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            giveAt=date.strftime("%m/%d %H:%M")
            ent={
                '_id':str(item['_id']),
                'name':item['name'],
                'platform':item['platform'],
                'experience':item['experience'],
                'quality':item['quality'],
                'usefulness':item['usefulness'],
                'understanding':item['understanding'],
                'appearance':item['appearance'],
                'suggestion':item['suggestion'],
                'time':giveAt
            }
            f.append(ent)
        r=f[skip: skip+perPage]
        return jsonify({'result':r,'total':len(f)})
# 用于處理admin的feedback的查看
@app.route('/api/viewed/feedback',methods=['POST'])
def viewFeedback():
    data=request.get_json()
    if data is None:
        return "No data provided", 400
    token=data['token']
    platform=data['platform']
    id=data['id']
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'message': 'Unauthorized'}),401
    else:
        feedback.find_one_and_update(
            {'_id': ObjectId(id)},
            {
                '$set':{'view':True}
            }
        )
        return jsonify({'message': 'Viewed'})
# 與admin有關的API，用於搜集後端的report
@app.route('/api/retrieve/report',methods=['POST'])
def retrieveReport():
    data=request.get_json()
    if data is None:
        return "No data provided", 400
    token=data['token']
    platform=data['platform']
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'message': 'Unauthorized'}),401
    else:
        page = int(request.args.get('page', 1))
        perPage=10
        skip=(page-1)*perPage
        rep=[]
        for item in report.find({'view':False}):
            time=item['time']
            time=str(time)
            date=datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))
            giveAt=date.strftime("%m/%d %H:%M")
            ent={
                '_id':str(item['_id']),
                'plaintiffName':item['reporterName'],
                'plaintiffPlatform':item['reporterPlatform'],
                'reportedMsg':item['reportedMsg'],
                'reportReason':item['reportReason'],
                'reportDetail':item['reportDetail'],
                'defendantName':item['reportedPersonName'],
                'defendantPlatform':item['reportedPersonPlatform'],
                'time':giveAt
            }
            rep.append(ent)
        r=rep[skip: skip+perPage]
        return jsonify({'result':r,'total':len(rep)})
# Admin這邊用於ignore的API
@app.route('/api/ignore/report',methods=['POST'])
def ignoreReport():
    data=request.get_json()
    if data is None:
        return "No data provided", 400
    token=data['token']
    platform=data['platform']
    id=data['id']
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'message': 'Unauthorized'}),401
    else:
        report.find_one_and_update(
            {'_id': ObjectId(id)},
            {
                '$set':{'view':True}
            }
        )
        return jsonify({'message': 'Igonred'})
# admin禁言功能的API
@app.route('/api/admin/ban',methods=['POST'])
def ban():
    data=request.get_json()
    if data is None:
        return "No data provided", 400
    token=data['token']
    platform=data['platform']
    id=data['id']
    email=''
    url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
    res=requests.get(url)
    if res.status_code==200:
        userData=res.json()
        email=userData['email']
    result=admin.find_one({'email':email,'platform':platform})
    if result==None:
        return jsonify({'message': 'Unauthorized'}),401
    else:
        reportEnt=report.find_one({'_id': ObjectId(id)})
        report.find_one_and_update(
            {'_id': ObjectId(id)},
            {
                '$set':{'view':True}
            }
        )
        reportedName=reportEnt['reportedPersonName']
        reportedPlatform=reportEnt['reportedPersonPlatform']
        peDB.find_one_and_update(
            {'name':reportedName,'platform':reportedPlatform},
            {
                '$set': {'ban': True, 'view': False, 'ban_date': datetime.datetime.now()}
            }
        )
        reportList=report.find()
        for item in reportList:
            if item['reportedPersonName']==reportedName and item['reportedPersonPlatform']==reportedPlatform and item['_id']!=ObjectId(id):
                report.delete_one(item)
        ent={
            'name':reportedName,
            'platform':reportedPlatform,
        }
        socketio.emit('ban',ent)
        return jsonify({'message': 'Banned'})
@app.route('/api/check/ban',methods=['POST'])
def checkBan():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
    platform=data['platform']
    name=''
    if platform=='github':
        name=data['given_name']
    else:
        name=peDB.find_one({'_id':ObjectId(data['user_id'])})['name']
    tgtPE=peDB.find_one({'name':name,'platform':platform})
    if tgtPE['ban']==False:
        return jsonify({'ban': False})
    else:
        return jsonify({'ban': True, 'view': tgtPE['view']})
@app.route('/api/receive/ban',methods=['POST'])
def receiveBan():
    token=None
    if 'Authorization' in request.headers:
        token=request.headers["Authorization"].split(" ")[1]
    if not token:
        return {
            "message": "Authentication Token is missing!",
            "data": None,
            "error": "Unauthorized"
        }, 401
    data=jwt.decode(token, app.config["SECRET_KEY"], algorithms=["HS256"])
    platform=data['platform']
    name=''
    if platform=='github':
        name=data['given_name']
    else:
        name=peDB.find_one({'_id':ObjectId(data['user_id'])})['name']
    tgtPE=peDB.find_one_and_update(
        {'name':name,'platform':platform},
        {
            '$set':{'view': True}
        }
    )
    return jsonify({'result':tgtPE['view']})
# @app.route('/api/update/feedback',methods=['POST'])
# def updateFeedback():
#     try:
#         data = request.get_json()
#         if data is None:
#             return "No data provided", 400
#         print(data)
#         userInformation=data.get('userInformation')
#         fb=data.get('feedback')
#         platform=userInformation['platform']
#         token=userInformation['token']
#         name=''
#         if platform=='github':
#             url='https://api.github.com/user'
#             headers={'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version':'2022-11-28'}
#             res=requests.get(url,headers=headers)
#             if res.status_code==200:
#                 user_data=res.json()
#                 name=user_data['login']
#         else:
#             url='https://www.googleapis.com/oauth2/v3/userinfo?access_token='+token
#             res=requests.get(url)
#             if res.status_code==200:
#                 userData=res.json()
#                 name=userData['email']
#         feedback.find_one_and_update(
#             {
#                 'name':name,
#                 'platform':platform
#             },
#             {
#                 '$set':{
#                     'experience': fb['experience'],
#                     'quality': fb['quality'],
#                     'usefulness': fb['usefulness'],
#                     'understanding': fb['understanding'],
#                     'appearance': fb['appearance'],
#                     'suggestion': fb['suggestion'],
#                     'numberOfSubmit': fb['numberOfSubmit']
#                 }
#             }
#         )
#         return jsonify({"message":"Remember the maxium for a user in 1 year to give feedback is 10, so check carefully before submitting."})
#     except Exception as e:
#         return jsonify({"message":"Error", "error": str(e)})
if __name__ == '__main__':
    # app.debug = True
    # app.run()
    scheduler.add_job(func=resetBan, trigger="interval", days=1)
    scheduler.start()
    atexit.register(lambda: scheduler.shutdown())
    # app.run(debug = True)
    socketio.run(app, host='0.0.0.0', debug=True)