import { ComponentFixture, TestBed } from '@angular/core/testing';

import { AllocationResults } from './allocation-results';

describe('AllocationResults', () => {
  let component: AllocationResults;
  let fixture: ComponentFixture<AllocationResults>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [AllocationResults]
    })
    .compileComponents();

    fixture = TestBed.createComponent(AllocationResults);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
