'''
Amazon is building "Amazing Map," a competitor to Google Maps. Its selling
point is that it calculates the fare for a route. A route is just a list of
stops, and each stop is one of three types:

- A ferry stop charges a flat $1.00.
- A bus stop charges $0.25 — but it's free for seniors and children.
- A tollway station charges $1.25 — but only $0.75 if the rider has opted
  into paperless billing.

I'd like you to write a FareCalculator class with a getTotalFare() method that
returns the total fare for a trip, given the stops and the rider.

2. Now product comes to you with a new requirement: we're adding train
   stops. A train stop charges a flat $2.00. Go ahead and add support for it.

3. the pricing team changes these fares and discounts all the
   time — sometimes weekly, often as a promotion. They are not engineers, and we
   absolutely cannot do a code change and a deployment every time a price moves.
   The numbers and the discount rules need to live in configuration or come from
   a pricing service, not be baked into your code. How does your design change
   to support that? -- this was just theory as time was less

4. Now discounts get richer. A rider can qualify for several at once — say a
   senior who also has a monthly pass, or a paperless rider who also enters a
   promo code that's 10% off. And marketing adds new discount types constantly.
   Show me how you'd handle multiple discounts that can combine. -- this was just theory as time was less

ferry, bus, tollway

bus, bus, ferry, ferry

children < 8 years
senior > 65 years

          base   discount

ferry | |
bus | |
tollway | 1.25 | 0.75$, isPaperless | flat amount decreased (-0.75$)
train | 3.00 | 0.5%, isParperless | percentage discount (50% off)

prices = {
"train" : 2.0,
"bus"
}

stop, coditoion, isPercent, isFlat, amount

cost = price \* (amount / 100)
cost = price - amount
'''
class Discount:
def **init**(stop, condition isPercent, isFlat, amount):
self.stop = stop
self.condition = condi
self.isPercent = False
self.isFlat = False
self.amount = amount
self.isPass = False

    def flatDiscount(coast, amount):
        cost -= amount
        return cost

    def percentDiscount(coast, amount):
        cost = cost * (amount / 100)
        return cost

class Stops:
def **init**(self, prices):

    def getTrainPrice():
        cost = self.prices["train"]
        return cost
    def getBusPrice():

    def getTrainDiscount(discont):
        return trainPrice * discont

class FareCalculator:
def **init**(self, age, isPaperless, stops):
self.age = age
self.isPaperless = False
self.stops = []

    def getTotalFare(age, isPaperless, stops, prices, condition):
        cost = 0
        for stop in stops:
            if stop == 'ferry':
                cost += 1
            if stop == 'bus':
                if age < 8 or age > 65:
                    continue
                else:
                    cost += 0.25
            if stop == 'tollway':
                if isPaperless:
                    cost += 0.75
                else:
                    cost += 1.25
            if stop == 'train':
                cost += 2
        return cost

prices= {}
stops = Stops(prices)  
fare = FareCalculator()
fare.getTotalFare(age, stops)

0 + .25 + .25 + 1 + 1 + 2 = 4.5
0 + 1 + 0.75 = 1.75
