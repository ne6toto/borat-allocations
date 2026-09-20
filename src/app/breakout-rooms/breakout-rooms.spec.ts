import { ComponentFixture, TestBed } from '@angular/core/testing';

import { BreakoutRooms } from './breakout-rooms';

describe('BreakoutRooms', () => {
  let component: BreakoutRooms;
  let fixture: ComponentFixture<BreakoutRooms>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [BreakoutRooms]
    })
    .compileComponents();

    fixture = TestBed.createComponent(BreakoutRooms);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
