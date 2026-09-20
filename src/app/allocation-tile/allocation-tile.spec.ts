import { ComponentFixture, TestBed } from '@angular/core/testing';

import { AllocationTile } from './allocation-tile';

describe('AllocationTile', () => {
  let component: AllocationTile;
  let fixture: ComponentFixture<AllocationTile>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [AllocationTile]
    })
    .compileComponents();

    fixture = TestBed.createComponent(AllocationTile);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
